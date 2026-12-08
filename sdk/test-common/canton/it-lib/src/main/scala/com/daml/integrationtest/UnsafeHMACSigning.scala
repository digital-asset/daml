// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.daml
package integrationtest

import com.auth0.jwt.algorithms.Algorithm
import com.daml.jwt.{DecodedJwt, Jwt, WithExecuteUnsafe}
import com.daml.jwt.{Error => JwtError}
import java.nio.charset.Charset

// Largely copied from base/daml-jwt/src/main/scala/com/daml/jwt/JwtSigner.scala in Canton repo
// Only for testing use
private[integrationtest] object UnsafeHMACSigning extends WithExecuteUnsafe {
  private val charset = Charset.forName("ASCII")

  private def str(bs: Array[Byte]) = new String(bs, charset)

  private def base64Encode(a: DecodedJwt[String]): Either[JwtError, DecodedJwt[Array[Byte]]] =
    a.transform(base64Encode)

  private def base64Encode(str: String): Either[JwtError, Array[Byte]] =
    base64Encode(str.getBytes)

  private def base64Encode(bs: Array[Byte]): Either[JwtError, Array[Byte]] =
    UnsafeBase64
      .encodeWithoutPadding(bs)
      .left
      .map(_.within(Symbol("JwtSigner.base64Encode")))

  def sign(secret: String, jwt: DecodedJwt[String]): Either[JwtError, Jwt] =
    for {
      base64Jwt <- base64Encode(jwt)

      algorithm <- executeUnsafe(Algorithm.HMAC256(secret), Symbol("HMAC256.sign"))

      signature <- executeUnsafe(
        algorithm.sign(base64Jwt.header, base64Jwt.payload),
        Symbol("HMAC256.sign"),
      )

      base64Signature <- base64Encode(signature)

    } yield Jwt(
      s"${str(base64Jwt.header): String}.${str(base64Jwt.payload)}.${str(base64Signature): String}"
    )
}

// Largely copied from base/daml-jwt/src/main/scala/com/daml/jwt/Base64.scala in Canton repo
// Only for testing use
private object UnsafeBase64 extends WithExecuteUnsafe {

  private val defaultEncoder = java.util.Base64.getUrlEncoder

  private val encoderWithoutPadding = java.util.Base64.getUrlEncoder.withoutPadding

  private val defaultDecoder = java.util.Base64.getUrlDecoder

  def encode(bs: Array[Byte]): Either[JwtError, Array[Byte]] =
    encode(defaultEncoder, bs)

  def encodeWithoutPadding(bs: Array[Byte]): Either[JwtError, Array[Byte]] =
    encode(encoderWithoutPadding, bs)

  private def encode(
      encoder: java.util.Base64.Encoder,
      bs: Array[Byte],
  ): Either[JwtError, Array[Byte]] =
    executeUnsafe(encoder.encode(bs), Symbol("Base64.encode"))

  def decode(base64str: String): Either[JwtError, String] =
    executeUnsafe(new String(defaultDecoder.decode(base64str)), Symbol("Base64.decode"))
}
