// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.daml.lf
package engine
package script

import com.daml.grpc.adapter.ExecutionSequencerFactory
import com.digitalasset.daml.lf.script.converter.ConverterException
import com.daml.tls.TlsConfiguration
import com.digitalasset.canton.ledger.client.LedgerClient
import com.digitalasset.canton.ledger.client.configuration.{
  CommandClientConfiguration,
  LedgerClientChannelConfiguration,
  LedgerClientConfiguration,
}
import com.digitalasset.canton.logging.NamedLoggerFactory
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.version.{
  InterpretationConfig => CantonInterpretationConfig,
  ProtocolVersion,
}
import com.digitalasset.daml.lf.archive.Dar
import com.digitalasset.daml.lf.data.Ref
import com.digitalasset.daml.lf.data.Ref._
import com.digitalasset.daml.lf.engine.script.ParticipantsJsonProtocol.ContractIdFormat
import com.digitalasset.daml.lf.engine.script.ledgerinteraction.{
  GrpcLedgerClient,
  IdeLedgerClient,
  ScriptLedgerClient,
}
import com.digitalasset.daml.lf.engine.script.v2.ledgerinteraction.grpcLedgerClient.AdminLedgerClient
import com.digitalasset.daml.lf.interpretation.InterpretationConfig
import com.digitalasset.daml.lf.language.Ast._
import com.digitalasset.daml.lf.script.IdeLedger
import com.digitalasset.daml.lf.engine.ScriptEngine.{
  ExtendedValue,
  defaultCompilerConfig,
  makeUnsafeCoerce,
}
import com.digitalasset.daml.lf.speedy.MachineLogger
import com.digitalasset.daml.lf.value._
import com.digitalasset.daml.lf.value.Value._
import com.digitalasset.daml.lf.value.json.ApiCodecCompressed
import com.typesafe.scalalogging.StrictLogging
import org.apache.pekko.stream.Materializer
import cats.data.NonEmptySet
import com.digitalasset.daml.lf.language.PackageInterface
import cats.instances.either._
import cats.instances.sortedMap._
import cats.instances.option._
import cats.instances.future._
import cats.syntax.traverse._
import cats.{Applicative, Traverse, Eval}
import cats.data.NonEmptyList
import spray.json._
import scala.collection.immutable.SortedMap

import java.nio.file.Path
import scala.concurrent.{ExecutionContext, Future}

object LfValueCodec extends ApiCodecCompressed(false, false)

case class Participant(participant: String) extends Ordered[Participant] {
  def compare(that: Participant): Int = this.participant compare that.participant
}

case class ApiParameters(
    host: String,
    port: Int,
    access_token: Option[String],
    user_id: Option[Option[Ref.UserId]],
    adminPort: Option[Int] = None,
)
case class Participants[+T](
    default_participant: Option[T],
    participants: SortedMap[Participant, T],
    party_participants: SortedMap[Party, Participant],
) {
  private def getPartyParticipant(party: Party): Either[String, T] =
    party_participants.get(party) match {
      case None =>
        default_participant.toRight(s"No participant for party $party and no default participant")
      case Some(participant) => getParticipant(Some(participant))
    }
  def getPartiesParticipant(parties: NonEmptySet[Party]): Either[String, T] = {
    for {
      participants <- NonEmptyList[Party](parties.head, parties.tail.toList)
        .traverse(getPartyParticipant(_))
      participant <-
        if (participants.forall(_ == participants.head)) {
          Right(participants.head)
        } else {
          Left(
            s"All parties must be on the same participant but parties were allocated as follows: ${parties.toSortedSet.toList
                .zip(participants.toList)}"
          )
        }
    } yield participant
  }

  def getParticipant(participantOpt: Option[Participant]): Either[String, T] =
    participantOpt match {
      case None =>
        default_participant.toRight(s"No default participant")
      case Some(participant) =>
        participants
          .get(participant)
          .orElse(default_participant)
          .toRight(s"No participant $participant and no default participant")
    }

  def assertGetParticipantFuture(participant: Option[Participant]): Future[T] =
    getParticipant(participant).fold(
      err => Future.failed(new RuntimeException(err)),
      p => Future.successful(p),
    )

  def assertGetParticipantFuture(participant: Participant): Future[T] =
    assertGetParticipantFuture(Some(participant))

  def map[A](f: T => A): Participants[A] =
    copy(
      default_participant = default_participant.map(f),
      participants = participants.transform((_, v) => f(v)),
    )
}

object Participants {
  implicit val darTraverse: Traverse[Participants] = new Traverse[Participants] {
    override def map[A, B](fa: Participants[A])(f: A => B): Participants[B] =
      Participants[B](
        fa.default_participant.map(f),
        fa.participants.map({ case (k, v) =>
          (k, f(v))
        }),
        fa.party_participants,
      )

    override def foldLeft[A, B](fa: Participants[A], b: B)(f: (B, A) => B): B = {
      import cats.syntax.foldable._
      fa.participants.values.foldLeft(fa.default_participant.foldLeft(b)(f))(f)
    }

    override def foldRight[A, B](fa: Participants[A], lb: Eval[B])(
        f: (A, Eval[B]) => Eval[B]
    ): Eval[B] = {
      import cats.syntax.foldable._
      fa.default_participant.foldRight(fa.participants.values.foldRight(lb)(f))(f)
    }

    override def traverse[G[_], A, B](
        fa: Participants[A]
    )(f: A => G[B])(implicit appG: Applicative[G]): G[Participants[B]] = {
      import cats.syntax.traverse._
      val gb: G[Option[B]] = fa.default_participant.traverse(f)
      val gbs: G[SortedMap[Participant, B]] = fa.participants.traverse(f)
      appG.map2(gb, gbs)((b, bs) => Participants(b, bs, fa.party_participants))
    }
  }
}

object ParticipantsJsonProtocol extends DefaultJsonProtocol {
  implicit object ParticipantFormat extends JsonFormat[Participant] {
    def read(value: JsValue) = value match {
      case JsString(s) => Participant(s)
      case _ => deserializationError("Expected Participant string")
    }
    def write(p: Participant) = JsString(p.participant)
  }
  implicit object PartyFormat extends JsonFormat[Party] {
    def read(value: JsValue) = value match {
      case JsString(s) => Party.fromString(s).fold(deserializationError(_), identity)
      case _ => deserializationError("Expected Party string")
    }
    def write(p: Party) = JsString(p)
  }
  implicit val ContractIdFormat: JsonFormat[ContractId] =
    new JsonFormat[ContractId] {
      override def write(obj: ContractId) =
        JsString(obj.coid)
      override def read(json: JsValue) = json match {
        case JsString(s) =>
          ContractId.fromString(s).fold(deserializationError(_), identity)
        case _ => deserializationError("ContractId must be a string")
      }
    }
  implicit object UserIdFormat extends JsonFormat[Option[Ref.UserId]] {
    def read(value: JsValue) = value match {
      case JsString(s) => Some(s).filter(_.nonEmpty).map(Ref.UserId.assertFromString)
      case _ => deserializationError("Expected UserId string")
    }
    def write(id: Option[Ref.UserId]) = JsString(id.getOrElse(""))
  }
  implicit def sortedMapFormat[K, V](implicit
      formatK: JsonFormat[K],
      formatV: JsonFormat[V],
      ordK: Ordering[K],
  ): JsonFormat[SortedMap[K, V]] = {
    val mf = mapFormat[K, V]
    new JsonFormat[SortedMap[K, V]] {
      override def write(obj: SortedMap[K, V]) = mf.write(obj.toMap)
      override def read(js: JsValue) = SortedMap.from(mf.read(js))
    }
  }
  implicit val apiParametersFormat: RootJsonFormat[ApiParameters] = jsonFormat5(ApiParameters)
  implicit val participantsFormat: RootJsonFormat[Participants[ApiParameters]] = jsonFormat3(
    Participants[ApiParameters]
  )
}

// Daml script, either an Action that can be executed immediately, or a
// Function that requires an argument.
sealed abstract class ScriptAction extends Product with Serializable {
  def id: Identifier
  def scriptIds: ScriptIds
}
object ScriptAction {
  final case class NoParam(id: Identifier, scriptIds: ScriptIds) extends ScriptAction
  final case class Param(
      id: Identifier,
      paramType: Type,
      param: Option[Value] = None,
      scriptIds: ScriptIds,
  ) extends ScriptAction {
    def apply(arg: Value): Param = Param(id, paramType, Some(arg), scriptIds)
  }

  def fromIdentifier(
      compiledPackages: CompiledPackages,
      scriptId: Identifier,
  ): Either[String, ScriptAction] = {
    val script = compiledPackages.pkgInterface.lookupValue(scriptId).left.map(_.pretty)
    script.flatMap {
      case GenDValue(TApp(TApp(TBuiltin(BTArrow), param), result), _) =>
        for {
          scriptIds <- ScriptIds.fromType(result)
        } yield ScriptAction.Param(scriptId, param, None, scriptIds)
      case GenDValue(ty, _) =>
        for {
          scriptIds <- ScriptIds.fromType(ty)
        } yield ScriptAction.NoParam(scriptId, scriptIds)
    }
  }
}

object Script {
  final case class FailedCmd(description: String, stackTrace: StackTrace, cause: Throwable)
      extends RuntimeException(
        s"""Command ${description} failed: ${Option(cause.getMessage).getOrElse(cause)}
          |Daml stacktrace:
          |${stackTrace.pretty()}""".stripMargin,
        cause,
      )
}

object Runner {

  final case object CanceledByRequest extends RuntimeException
  final case object TimedOut extends RuntimeException

  val namedLoggerFactory: NamedLoggerFactory = NamedLoggerFactory("daml-script", "")

  val BLANK_USER_ID: Option[Ref.UserId] = None
  val DEFAULT_USER_ID: Option[Ref.UserId] = Some(
    Ref.UserId.assertFromString("daml-script")
  )
  private[script] def connectApiParameters(
      params: ApiParameters,
      tlsConfig: TlsConfiguration,
      maxInboundMessageSize: Int,
  )(implicit
      ec: ExecutionContext,
      seq: ExecutionSequencerFactory,
      traceContext: TraceContext,
  ): Future[GrpcLedgerClient] = {
    val userId = params.user_id.getOrElse(
      // If a user id was not supplied, but an access token was,
      // we leave the user id empty so that the ledger will
      // determine it from the access token.
      if (params.access_token.nonEmpty) BLANK_USER_ID else DEFAULT_USER_ID
    )
    val clientConfig = LedgerClientConfiguration(
      userId = userId.getOrElse(""),
      commandClient = CommandClientConfiguration.default,
      token = () => params.access_token,
    )
    val clientChannelConfig = LedgerClientChannelConfiguration(
      sslContext = tlsConfig.client(),
      maxInboundMessageSize = maxInboundMessageSize,
    )
    for {
      ledgerClient <- LedgerClient.singleHost(
        params.host,
        params.port,
        clientConfig,
        clientChannelConfig,
        namedLoggerFactory,
      )
      maybeAdminLedgerClient <- params.adminPort
        .traverse(adminPort =>
          AdminLedgerClient.singleHostWithUnknownParticipantId(
            params.host,
            adminPort,
            clientConfig.token(),
            clientChannelConfig,
          )
        )
    } yield GrpcLedgerClient(ledgerClient, userId, maybeAdminLedgerClient)
  }
  // We might want to have one config per participant at some point but for now this should be sufficient.
  def connect(
      participantParams: Participants[ApiParameters],
      tlsConfig: TlsConfiguration,
      maxInboundMessageSize: Int,
  )(implicit
      ec: ExecutionContext,
      seq: ExecutionSequencerFactory,
      traceContext: TraceContext,
  ): Future[Participants[GrpcLedgerClient]] = {
    for {
      defaultClient <- participantParams.default_participant.traverse(x =>
        connectApiParameters(x, tlsConfig, maxInboundMessageSize)
      )
      participantClients <- participantParams.participants.traverse(v =>
        connectApiParameters(v, tlsConfig, maxInboundMessageSize)
      )
    } yield Participants(defaultClient, participantClients, participantParams.party_participants)
  }

  def ideLedgerClient(
      compiledPackages: PureCompiledPackages,
      machineLogger: MachineLogger,
      // We only set the snapshotDir when the IDE ledger client is created from the CLI
      snapshotDir: Option[Path] = None,
  ): Future[Participants[IdeLedgerClient]] =
    Future.successful(
      Participants(
        default_participant =
          Some(new IdeLedgerClient(compiledPackages, machineLogger, () => false, snapshotDir)),
        participants = SortedMap.empty,
        party_participants = SortedMap.empty,
      )
    )

  trait IdeLedgerContext {
    def currentSubmission: Option[CurrentSubmission]
    def ledger: IdeLedger
  }

  // Executes a Daml script
  //
  // Looks for the script in the given DAR, applies the input value as an
  // argument if provided, and runs the script with the given participants.
  def run(
      dar: Dar[(PackageId, Package)],
      scriptId: Identifier,
      inputValue: Option[JsValue],
      initialClients: Participants[ScriptLedgerClient],
      timeMode: ScriptTimeMode,
  )(implicit
      ec: ExecutionContext,
      esf: ExecutionSequencerFactory,
      mat: Materializer,
  ): Future[ExtendedValue] = {
    val darMap = SortedMap.from(dar.all)
    val majorVersion = dar.main._2.languageVersion.major
    val compiledPackages =
      PureCompiledPackages.assertBuild(darMap, defaultCompilerConfig)
    def convert(json: JsValue, typ: Type) = {
      val pkgIface = PackageInterface(SortedMap.from(dar.all))
      Converter(majorVersion).fromJsonValue(pkgIface, typ, json)
    }
    run(
      compiledPackages,
      scriptId,
      Some(convert(_, _)),
      inputValue,
      initialClients,
      timeMode,
    )
  }

  sealed abstract class IdeLedgerProtocolVersion(protocolVersion: ProtocolVersion) {
    override val toString: String = s"V${protocolVersion.toString.capitalize}"
    val interpretationConfig: InterpretationConfig =
      CantonInterpretationConfig.forProtocolVersion(protocolVersion)
  }
  object IdeLedgerProtocolVersion {
    final case object V36 extends IdeLedgerProtocolVersion(ProtocolVersion.v36)
    final case object V37 extends IdeLedgerProtocolVersion(ProtocolVersion.v37)
    final case object VDev extends IdeLedgerProtocolVersion(ProtocolVersion.dev)
    val all = List(V36, V37, VDev)
    // The latest stable protocol version of the Canton release this SDK is built against
    val latest: IdeLedgerProtocolVersion = new IdeLedgerProtocolVersion(ProtocolVersion.latest) {}
    def parseIdeLedgerProtocolVersion(str: String): Either[String, IdeLedgerProtocolVersion] =
      str.toLowerCase match {
        case "v36" | "36" => Right(V36)
        case "v37" | "37" => Right(V37)
        case "vdev" | "dev" => Right(VDev)
        case "latest" => Right(latest)
        case _ =>
          Left(
            s"Invalid protocol version \"$str\", choose from one of: ${all.map(_.toString).mkString(", ")}"
          )
      }

    val readIdeLedgerProtocolVersion: scopt.Read[IdeLedgerProtocolVersion] =
      scopt.Read.stringRead.map(
        parseIdeLedgerProtocolVersion(_)
          .fold(err => throw new IllegalArgumentException(err), identity)
      )
  }

  // Executes a Daml script
  //
  // Looks for the script in the given compiledPackages, applies the input
  // value as an argument if provided together with a conversion function,
  // and runs the script with the given participants.
  def run[X](
      compiledPackages: PureCompiledPackages,
      scriptId: Identifier,
      convertInputValue: Option[(X, Type) => Either[String, Value]],
      inputValue: Option[X],
      initialClients: Participants[ScriptLedgerClient],
      timeMode: ScriptTimeMode,
      machineLogger: MachineLogger = ScriptMachineLogger(),
      canceled: () => Option[RuntimeException] = () => None,
      ideLedgerProtocolVersion: IdeLedgerProtocolVersion = IdeLedgerProtocolVersion.latest,
  )(implicit
      ec: ExecutionContext,
      esf: ExecutionSequencerFactory,
      mat: Materializer,
  ): Future[ExtendedValue] =
    runWithOptionalIdeContext(
      compiledPackages,
      scriptId,
      convertInputValue,
      inputValue,
      initialClients,
      timeMode,
      machineLogger,
      canceled,
      ideLedgerProtocolVersion,
    )._1

  // Same as run above but requires use of IdeLedgerClient, gives additional context back
  def runIdeLedgerClient[X](
      compiledPackages: PureCompiledPackages,
      scriptId: Identifier,
      convertInputValue: Option[(X, Type) => Either[String, Value]],
      inputValue: Option[X],
      initialClient: IdeLedgerClient,
      timeMode: ScriptTimeMode,
      machineLogger: MachineLogger = ScriptMachineLogger(),
      canceled: () => Option[RuntimeException] = () => None,
      ideLedgerProtocolVersion: IdeLedgerProtocolVersion = IdeLedgerProtocolVersion.latest,
  )(implicit
      ec: ExecutionContext,
      esf: ExecutionSequencerFactory,
      mat: Materializer,
  ): (Future[ExtendedValue], IdeLedgerContext) = {
    val initialClients = Participants(Some(initialClient), SortedMap.empty, SortedMap.empty)
    val (resultF, oIdeLedgerContext) = runWithOptionalIdeContext(
      compiledPackages,
      scriptId,
      convertInputValue,
      inputValue,
      initialClients,
      timeMode,
      machineLogger,
      canceled,
      ideLedgerProtocolVersion,
    )
    (resultF, oIdeLedgerContext.get)
  }

  private def runWithOptionalIdeContext[X](
      compiledPackages: PureCompiledPackages,
      scriptId: Identifier,
      convertInputValue: Option[(X, Type) => Either[String, Value]],
      inputValue: Option[X],
      initialClients: Participants[ScriptLedgerClient],
      timeMode: ScriptTimeMode,
      machineLogger: MachineLogger,
      canceled: () => Option[RuntimeException],
      ideLedgerPV: IdeLedgerProtocolVersion,
  )(implicit
      ec: ExecutionContext,
      esf: ExecutionSequencerFactory,
      mat: Materializer,
  ): (Future[ExtendedValue], Option[IdeLedgerContext]) = {
    val script = data.assertRight(ScriptAction.fromIdentifier(compiledPackages, scriptId))
    val scriptAction: ScriptAction = (script, inputValue) match {
      case (script: ScriptAction.NoParam, None) => script
      case (script: ScriptAction.Param, Some(input)) =>
        convertInputValue match {
          case Some(f) =>
            f(input, script.paramType) match {
              case Left(msg) => throw new ConverterException(msg)
              case Right(arg) => script.apply(arg)
            }
          case None =>
            throw new RuntimeException(
              s"The script ${scriptId} requires an argument, but a converter was not provided"
            )
        }
      case (_: ScriptAction.NoParam, Some(_)) =>
        throw new RuntimeException(s"The script ${scriptId} does not take arguments.")
      case (_: ScriptAction.Param, None) =>
        throw new RuntimeException(s"The script ${scriptId} requires an argument.")
    }
    val runner = new Runner(compiledPackages, scriptAction, timeMode)
    runner.runWithClients(initialClients, machineLogger, canceled, ideLedgerPV.interpretationConfig)
  }

  def getPackageName(compiledPackages: CompiledPackages, pkgId: PackageId): Option[String] =
    compiledPackages.pkgInterface
      .lookupPackage(pkgId)
      .toOption
      .map(_.metadata.name.toString)
}

private[lf] class Runner(
    val compiledPackages: CompiledPackages,
    val script: ScriptAction,
    val timeMode: ScriptTimeMode,
) extends StrictLogging {
  // Daml script requires unsafe casting on Value payloads from the engine, for exercise results and such
  // This is implemented as a simple identity in the engine, but is untyped.
  // Since adding cross-sdk daml-script support, this dangerousCast is required in all daml-script versions in scope
  // so we iterate all daml-script packages and run the replacement.
  // This is safe, as this replacement only happens on the daml-script side. It cannot be used to introduce
  // unsafe coerce into contracts.
  val extendedCompiledPackages = {
    val damlScriptPackages: List[PackageId] = (for {
      (pkgId, pkg) <- compiledPackages.signatures
      if pkg.metadata.name.toString == "daml-script"
    } yield pkgId).toList
    val qName = QualifiedName(
      ModuleName.assertFromString("Daml.Script.Internal.LowLevel"),
      DottedName.assertFromString("dangerousCast"),
    )
    damlScriptPackages.foldLeft(compiledPackages) { (cPkgs, pkgId) =>
      makeUnsafeCoerce(cPkgs, Identifier(pkgId, qName))
    }
  }

  // Maps GHC unit ids to LF package ids. Used for location conversion.
  val knownPackages: SortedMap[String, PackageId] = SortedMap.from(for {
    entry <- compiledPackages.signatures
    (pkgId, pkg) = entry
  } yield (pkg.metadata.nameDashVersion -> pkgId))

  def runWithClients(
      initialClients: Participants[ScriptLedgerClient],
      machineLogger: MachineLogger = ScriptMachineLogger(),
      canceled: () => Option[RuntimeException] = () => None,
      interpretConfig: InterpretationConfig,
  )(implicit
      ec: ExecutionContext,
      esf: ExecutionSequencerFactory,
      mat: Materializer,
  ): (Future[ExtendedValue], Option[Runner.IdeLedgerContext]) = {
    val damlScriptName =
      Runner.getPackageName(compiledPackages, script.scriptIds.scriptTypePackageId)
    val stableScriptTypePackageName =
      "daml-script-stable-Daml-Script-Internal-LowLevel-Stable-Script"

    damlScriptName.getOrElse(
      throw new IllegalArgumentException("Couldn't get daml script package name")
    ) match {
      case "daml-script" | "daml3-script" | `stableScriptTypePackageName` =>
        new v2.Runner(this, initialClients, machineLogger, canceled, interpretConfig).getResult()
      case pkgName =>
        throw new IllegalArgumentException(
          s"Invalid daml script package name. Expected daml-script, daml3-script or $stableScriptTypePackageName, got $pkgName"
        )
    }
  }
}
