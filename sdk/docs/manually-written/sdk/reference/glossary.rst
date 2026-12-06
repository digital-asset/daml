.. Copyright (c) 2023 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
.. SPDX-License-Identifier: Apache-2.0


.. _glossary:

Glossary of concepts
####################

This glossary is **alphabetically sorted**. Use the TOC to find the entry you
are looking for.

..  .
     ▗▄▖
    ▐▌ ▐▌
    ▐▛▀▜▌
    ▐▌ ▐▌

.. _glos-active-contract:

Active Contract
***************

A created contract that is not yet :ref:`archived<glos-archived-contract>`.

.. _glos-application:

Application
***********

**Application**, **ledger client**, and **integration** are all terms for an
application that sits on top of the `ledger <#daml-ledger>`__. These usually
`read from the ledger <#reading-from-the-ledger>`_,
`send commands <#submitting-commands-writing-to-the-ledger>`__ to the ledger, or
both.

There's a lot of information available about application development, starting
with the :brokenref:`/app-dev/app-arch` page.


.. _glos-archived-contract:

Archived Contract
*****************

When a `contract <#contract>`__ is created on a `ledger <#daml-ledger>`__, it
becomes **active**. But that doesn't mean it will remain active forever: it can
be **archived**. This can happen:

- if the `signatories <#signatory>`__ of the contract decide to archive it
- if a `consuming choice <#consuming-choice>`__ is exercised on the contract

Once the contract is archived, it is no longer valid, and `choices <#choice>`__
on the contract can no longer be exercised.

Assistant
*********

.. warning::

   Daml Assistant is deprecated from 3.4.x, and will be removed in 3.5. Use :subsiteref:`dpm <dpm>`
   instead. Refer to the ``dpm`` :subsiteref:`migration guide
   <dpm-daml-assistant-to-dpm-migration>` for more details.

Daml Assistant is a command-line tool for many tasks related to Daml. Using it,
you can create Daml projects, compile Daml projects into
`.dar files <#glos-dar-file>`__, launch other developer tools, and download new
SDK versions.

See :subsiteref:`daml-assistant`.


.. _glos-authorization:

Authorization
*************

The Daml runtime checks that every submitted transaction is **well-authorized**,
according to the :externalref:`authorization rules of the ledger model
<da-model-integrity>`, which guarantee the integrity of the underlying ledger.

A Daml update is the composition of update actions created with one of the items
in the table below. A Daml update is well-authorized when **all** its contained
update actions are well-authorized. Each operation has an associated set of
parties that need to authorize it:

.. list-table:: Updates and required authorization
   :header-rows: 1

   * - Update action
     - Type
     - Authorization
   * - ``create``
     - ``(Template c) => c -> Update (ContractId c)``
     - All signatories of the created contract
   * - ``exercise``
     - ``ContractId c -> e -> Update r``
     - All controllers of the choice
   * - ``fetch``
     - ``ContractId c -> e -> Update r``
     - One of the union of signatories and observers of the fetched contract
   * - ``fetchByKey``
     - ``k -> Update (ContractId c, c)``
     - Same as ``fetch``
   * - ``lookupByKey``
     - ``k -> Update (Optional (ContractId c))``
     - All key maintainers

At runtime, the Daml execution engine computes the required authorizing parties
from this mapping. It also computes which parties have given authorization to
the update in question. A party gives authorization to an update in one of two
ways:

- It is the signatory of the contract that contains the update action.
- It is an element of the controllers executing the choice containing the update
  action.

Only if all required parties have given their authorization to an update action,
the update action is well-authorized and therefore executed. A missing
authorization leads to the abortion of the update action and the failure of the
containing transaction.

It is noteworthy, that authorizing parties are always determined only from the
local context of a choice in question, that is, its controllers and the
contract's signatories. Authorization is never inherited from earlier execution
contexts.

..  .
    ▗▄▄▖
    ▐▌ ▐▌
    ▐▛▀▚▖
    ▐▙▄▞▘



..  .
     ▗▄▄▖
    ▐▌
    ▐▌
    ▝▚▄▄▖

.. _glos-canton-ledger:

Canton Ledger
*************

A Canton ledger is a privacy-enabled Daml ledger implemented using the Canton
application, nodes, and protocol.


.. _glos-canton-protocol:

Canton Protocol
***************

The Canton protocol is the technology that synchronizes `participant nodes
<#participant-node>`__ across any Daml-enabled blockchain or database. The
Canton protocol not only makes Daml applications portable between different
underlying `synchronization technologies <#synchronization-technology>`__, but
also allows applications to transact with each other across them.


.. _glos-choice:

Choice
******

A **choice** is something that a `party <#party>`__ can `exercise <#exercise>`__
on a `contract <#contract>`__. You write code in the choice body that specifies
what happens when the choice is exercised: for example, it could create a new
contract.

Choices give one a way to transform the data in a contract: while the contract
itself is immutable, you can write a choice that `archives
<#active-contract-archived-contract>`__ the contract and creates a new version
of it with updated data.

A choice can only be exercised by its `controller <#controller>`__. Within the
choice body, you have the `authorization <#authorization-signing>`__ of all of
the contract's `signatories <#signatory>`__.

For full documentation on choices, see :ref:`reference-choices`.

See also :ref:`glos-consuming-choice`, :ref:`glos-preconsuming-choice`,
:ref:`glos-postconsuming-choice`, :ref:`glos-nonconsuming-choice`.

Choice Observer
***************

A **choice observer** is a `party <#party>`__ on a `choice <#choice>`__. Choice
observers are guaranteed to see the choice being exercised and all its
consequences with it.

Command
*******

A **command** is an instruction to add a transaction to the
`ledger <#daml-ledger>`__.

Command Completion Service
**************************

Use the **Command Completion Service** to find out whether or not
`commands you have submitted <#submitting-commands-writing-to-the-ledger>`__
have completed, and what their status was. See
:ref:`command-completion-service`.

Command Service
***************

Use the **Command Service** when you want to
`submit a command <#submitting-commands-writing-to-the-ledger>`__ and wait for
it to be executed. See :ref:`command-service`.

Command Submission Service
**************************

Use the **Command Submission Service** to
`submit commands <#submitting-commands-writing-to-the-ledger>`__ - either create
commands or exercise commands - to the `ledger <#daml-ledger>`__. See
:ref:`command-submission-service`.

Commit
******

.. admonition:: Stub
   :class: tip

   This is a stub, documentation has yet to be written.


Composability
*************

Composability is the ability of a participant to extend an existing system with
new Daml applications or new topologies unilaterally without requiring
cooperation from anyone except the directly involved participants who wish to be
part of the new application functionality.

Conformance
***********

.. admonition:: Stub
   :class: tip

   This is a stub, documentation has yet to be written.

Consensus
*********

The Canton protocol does not use PBFT or any similar consensus algorithm. There
is no proof of work or proof of stake involved. Instead, Canton uses a variant
of a stakeholder-based two-phase commit protocol. As such, only stakeholders of
a transaction are involved in it and need to process it, providing efficiency,
privacy, and horizontal scalability. Canton-based ledgers are resilient to
malicious participants as long as there is at least a single honest participant.
A sync domain integration itself might be using the consensus mechanism of the
underlying platform, but participant nodes will not be involved in that process.

Consistency
***********

.. admonition:: Stub
   :class: tip

   This is a stub, documentation has yet to be written.


.. _glos-consuming-choice:

Consuming Choice
****************

A **consuming choice** means that, when the choice is exercised, the `contract
<#contract>`__ it is on will be `archived
<#active-contract-archived-contract>`__. The alternative is a `nonconsuming
choice <#nonconsuming-choice>`__.

Consuming choices can be `preconsuming <#preconsuming-choice>`__ or
:ref:`postconsuming<glos-postconsuming-choice>`.

See also :ref:`glos-choice`.

Contract
********

**Contracts** are items on a `ledger <#daml-ledger>`__. They are created from
 blueprints called `templates <#template>`__, and include:

- data (parameters)
- roles (`signatory`_, `observer`_)
- `choices <#choice>`__ (and `controllers <#controller>`__)

Contracts are immutable: once they are created on the ledger, the information in
the contract cannot be changed. The only thing that can happen to them is that
they can be `archived <#active-contract-archived-contract>`__.

Contract Key
************

A **contract key** allows you to uniquely identify a `contract <#contract>`__ of
a particular `template <#template>`__, similar to a primary key in a database
table.

A contract key requires a `maintainer <#maintainer>`__: a simple key would be
something like a tuple of text and maintainer, like ``(accountId, bank)``.

See :ref:`contractkeys`.

Controller
**********

A **controller** is a `party <#party>`__ that is able to `exercise
<#exercise>`__ a particular `choice <#choice>`__ on a particular `contract
<#contract>`__.

Controllers must be at least an `observer`_, otherwise they can't see the
contract to exercise it on. But they don't have to be a `signatory`_. this
enables the :ref:`propose-accept pattern <propose-accept>`.


.. _glos-daml-test-coverage:

Coverage
********

.. admonition:: Stub
   :class: tip

   This is a stub, documentation has yet to be written.

Create
******

A **create** is an update that creates a `contract <#contract>`__ on the
`ledger <#daml-ledger>`__.

Contract creation requires `authorization <#authorization-signing>`__ from all
its `signatories <#signatory>`__, or the create will fail. For how to get
authorization, see the :ref:`propose-accept <propose-accept>` and
:ref:`multi-party agreement <patterns-multiparty-agreement>` patterns.

A `party <#party>`__ `submits <#submitting-commands-writing-to-the-ledger>`__ a
create `command <#commands>`__.

See :ref:`reference-updates`.

Create (trans)action
********************

.. admonition:: Stub
   :class: tip

   This is a stub, documentation has yet to be written.

..  .
    ▗▄▄▄
    ▐▌  █
    ▐▌  █
    ▐▙▄▄▀


.. _glos-dalf-file:

DALF File
*********

A file ``.dafl`` extension that contains :ref:`daml-lf`. Component of a
:ref:`glos-dar-file`.

Daml
****

Daml is a platform for building and running sophisticated, multi-party
applications. At its core, it contains a smart contract :ref:`language
<glos-daml-language>` and `tooling <#developer-tools>`__ that defines the
schema, semantics, and execution of transactions between parties. Daml includes
`Canton <#canton-ledger>`__, a privacy-enabled distributed ledger that is
enhanced when deployed with complementary blockchains.


.. _glos-daml-drivers:

Daml Drivers
**************

Daml drivers enable a `ledger <#daml-ledger>`__ to be implemented on top of
different `synchronization technologies <#synchronization-technology>`__; a
database or distributed ledger technology.


.. _glos-daml-source-files:

Daml Files
**********

Daml Files are files of extension ``.daml`` that contain programs in the Daml
smart contract language. :ref:`smart-contract-development`.


.. _glos-daml-language:

Daml Language
*************

The Daml language is a purpose-built language for rapid development of
composable multi-party applications. It is a modern, ergonomically designed
functional language that carefully avoids many of the pitfalls that hinder
multi-party application development in other languages.


.. _glos-daml-ledger:

Daml Ledger
***********

A Daml ledger is a distributed ledger system running `Daml smart contracts
<#contract>`__ according to the :externalref:`Daml ledger model <da-ledgers>`
and exposes the Daml Ledger APIs. All current implementations of Daml ledgers
consist of a Daml driver that utilizes an underlying Synchronization Technology
to either implement the Daml ledger directly or to run the Canton protocol.


.. _daml-script:

Daml Script
***********

**Daml Script** provides a way of testing Daml code during development. You can
 run Daml Script inside `Daml Studio <#daml-studio>`__.

They're useful for:

- expressing clearly the intended workflow of your `contracts <#contract>`__
- ensuring that parties can exclusively create contracts, observe contracts, and
  exercise choices that they are meant to
- acting as regression tests to confirm that everything keeps working correctly

In Daml Studio, Daml Script runs in an emulated ledger. You specify a linear
sequence of actions that various parties take, and these are evaluated in order,
according to the same consistency, authorization, and privacy rules as they
would be on a Daml ledger. Daml Studio shows you the resulting
`transaction <#transactions>`__ graph, and (if a Daml Script fails) what caused
it to fail.

See :ref:`test-using-scripts`.


.. _glos-daml-studio:

Daml Studio
***********

**Daml Studio** is a plugin for Visual Studio Code, and is the IDE for writing
 Daml code.

See :ref:`daml-studio`.


.. _glos-daml-test:

Daml Test
**********

Test by executing :ref:`daml-script` against the :ref:`glos-ide-ledger`.


.. _daml-lf:

Daml-LF
*******

When you compile Daml source code into a :ref:`.dar file <glos-dar-file>`,
the underlying format is **Daml-LF**. Daml-LF is similar to Daml, but is
stripped down to a core set of features. The relationship between the surface
Daml syntax and Daml-LF is loosely similar to that between Java and JVM
bytecode.

As a user, you don't need to interact with Daml-LF directly. But internally,
it's used for:

- executing Daml code on the Ledger
- sending and receiving values via the Ledger API
- generating code in other languages for interacting with Daml models (often
  called “codegen”)

Daml-LF, when stored as a DALF file, can be inspected using :ref:`damlc's
inspect <glos-damlc-inspect>`


.. _glos-damlc:

Damlc
*****

See :ref:`glos-daml-compiler`.

Damle, Daml runtime, Daml execution engine
******************************************

.. TODO: when writing out this stub, splut into thee separate entries. One that
   contains the bulk of the explanation, and the two others a short sentence,
   and a ref to the big explanation.

.. admonition:: Stub
   :class: tip

   This is a stub, documentation has yet to be written.


.. _glos-dar-file:

DAR File
********

A Daml Archive file, known as a ``.dar`` file is the result of compiling Daml
code using :subsiteref:`dpm` which can be interpreted using a Daml interpreter.

You upload ``.dar`` files to a `ledger <#daml-ledger>`__ in order to be able to
create contracts from the templates in that file.

A ``.dar`` contains multiple ``.dalf`` :ref:`files<glos-dalf-file>`. A ``.dalf``
file is the output of a compiled Daml package or library. Its underlying format
is `Daml-LF <#daml-lf>`__.


.. _glos-dar-upgrades:

Dar Upgrading
*************

.. admonition:: Stub
   :class: tip

   This is a stub, documentation has yet to be written.


.. _glos-data-dependencies:

Data Dependencies
*****************

.. admonition:: Stub
   :class: tip

   This is a stub, documentation has yet to be written.


.. _glos-damlc-detail-level:

Detail Level (damlc)
********************

.. admonition:: Stub
   :class: tip

   This is a stub, documentation has yet to be written.

.. TODO describe what (kind of) information is printed at what detail level

.. TODO when done, REVISE SUMMARY in description of --detail flag

Disjunction Choice
******************

See :ref:`glos-flexible-controllers`.


.. _glos-dpm:

DPM
***

See :subsiteref:`DPM<dpm>`.

Drivers
*******

See :ref:`glos-daml-drivers`.


..  .
    ▗▄▄▄▖
    ▐▌
    ▐▛▀▀▘
    ▐▙▄▄▖

Events
******

.. admonition:: Stub
   :class: tip

   This is a stub, documentation has yet to be written.

Exercise
********

An **exercise** is an action that exercises a `choice <#choice>`__ on a
`contract <#contract>`__ on the `ledger <#daml-ledger>`__. If the choice is
`consuming <#consuming-choice>`__, the exercise will `archive
<#active-contract-archived-contract>`__ the contract; if it is
`nonconsuming <#nonconsuming-choice>`__, the contract will stay active.

Exercising a choice requires `authorization <#authorization-signing>`__ from all
of the `controllers <#controller>`__ of the choice.

A `party <#party>`__ `submits <#submitting-commands-writing-to-the-ledger>`__ an
exercise `command <#commands>`__.

See :ref:`reference-updates`.

Exercise (trans)action
**********************

.. admonition:: Stub
   :class: tip

   This is a stub, documentation has yet to be written.

..  .
    ▗▄▄▄▖
    ▐▌
    ▐▛▀▀▘
    ▐▌

Fetch (trans)action
*******************

.. admonition:: Stub
   :class: tip

   This is a stub, documentation has yet to be written.


.. _glos-flexible-controllers:

Flexible Controllers
********************

A **disjunction choice** has more than one `controller <#controller>`__.

If a contract uses **flexible controllers**, this means you don't specify the
controller of the `choice <#choice>`__ at `creation <#create>`__ time of the
`contract <#contract>`__, but at `exercise <#exercise>`__ time.


.. _glos-ghc:

GHC, and GHC as foundation of the Daml Compiler
***********************************************

.. admonition:: Stub
   :class: tip

   This is a stub, documentation has yet to be written.


..  .
     ▗▄▄▖
    ▐▌
    ▐▌▝▜▌
    ▝▚▄▞▘



..  .
    ▗▖ ▗▖
    ▐▌ ▐▌
    ▐▛▀▜▌
    ▐▌ ▐▌



..  .
    ▗▄▄▄▖
      █
      █
    ▗▄█▄▖


.. _glos-ide-ledger:

IDE Ledger
**********

.. admonition:: Stub
   :class: tip

   This is a stub, documentation has yet to be written.

A simulated/mocked version of the ledger, intened for unit tests.


.. _glos-incremental-builds:

Incremental Builds
******************

.. admonition:: Stub
   :class: tip

   This is a stub, documentation has yet to be written.


.. _glos-damlc-inspect:

Inspect
*******

The inspection tool of :ref:`glos-damlc` (called on the command line, using
:ref:`glos-dpm`, ``dpm damlc inspect``), allows you to parse and inspect both
:ref:`.dar and .dalf files<glos-dar-file>`. See
:ref:`how-to-parse-daml-archive-files`.

Integration (application)
*************************

**Application**, **ledger client**, and **integration** are all terms for an
application that sits on top of the `ledger <#daml-ledger>`__. See
:ref:`glos-application`.



..  .
       ▗▖
       ▐▌
       ▐▌
    ▗▄▄▞▘

Java Bindings
*************

An idiomatic Java library for writing
`ledger applications <#application-ledger-client-integration>`__. See
:ref:`component-howtos-application-development-java-client-libraries`.


..  .
    ▗▖ ▗▖
    ▐▌▗▞▘
    ▐▛▚▖
    ▐▌ ▐▌



..  .
    ▗▖
    ▐▌
    ▐▌
    ▐▙▄▄▖

Language
********

See :ref:`glos-daml-language`.

Ledger
******

See :ref:`glos-canton-ledger` or :ref:`glos-daml-ledger`.


.. _ledger-api:

Ledger API
**********

The **Ledger API** is an API that's exposed by any `ledger <#daml-ledger>`__ on
a participant node. Users access and manipulate the ledger state through the
Ledger API. There are two protocols available for the Ledger API: gRPC and JSON.
See the :subsiteref:`Ledger API reference <build_reference_ledger_api>`.

Ledger Client (application)
***************************

**Application**, **ledger client**, and **integration** are all terms for an
application that sits on top of the `ledger <#daml-ledger>`__. See
:ref:`glos-application`.

Library
*******

.. admonition:: Stub
   :class: tip

   This is a stub, documentation has yet to be written.


.. _glos-damlc-log-level:

Log Level (damlc)
*****************

.. admonition:: Stub
   :class: tip

   This is a stub, documentation has yet to be written.

.. TODO describe what (kind of) information is printed at what level (DEBUG,
   INFO, WARNING, ERROR)

..  .
     ▖  ▗▖
    ▐▛▚▞▜▌
    ▐▌  ▐▌
    ▐▌  ▐▌

Maintainer
**********

The **maintainer** is a `party <#party>`__ that is part of a `contract key
<#contract-key>`__. They must always be a `signatory`_ on the `contract
<#contract>`__ that they maintain the key for.

It's not possible for keys to be globally unique, because there is no party that
will necessarily know about every contract. However, by including a party as
part of the key, this ensures that the maintainer *will* know about all of the
contracts, and so can guarantee the uniqueness of the keys that they know about.

For documentation on contract keys, see :ref:`contractkeys`.

Mediator
********

The mediator is a service provided by the `sync domain <#domain>`__ and used by
the `Canton protocol <#canton-protocol>`__. The mediator acts as commit
coordinator, collecting individual transaction verdicts issued by validating
participants and aggregating them into a single result. The mediator does not
learn about the content of the transaction, they only learn about the involved
participants.

Module
******

.. admonition:: Stub
   :class: tip

   This is a stub, documentation has yet to be written.


.. _glos-multi-package:

Multi-package
*************

.. admonition:: Stub
   :class: tip

   This is a stub, documentation has yet to be written.


..  .
    ▗▖  ▗▖
    ▐▛▚▖▐▌
    ▐▌ ▝▜▌
    ▐▌  ▐▌

.. _glos-nonconsuming-choice:

Nonconsuming Choice
*******************

A **nonconsuming choice** does NOT `archive
<#active-contract-archived-contract>`__ the `contract <#contract>`__ it is on
when `exercised <#exercise>`__. This means the choice can be exercised more than
once on the same `contract <#contract>`__.

See also :ref:`glos-choice`.

..  .
     ▗▄▖
    ▐▌ ▐▌
    ▐▌ ▐▌
    ▝▚▄▞▘

Observer
********

An **observer** is a `party <#party>`__ on a `contract <#contract>`__. Being an
observer allows them to see that instance and all the information about it. They
do NOT have to `consent to <#authorization-signing>`__ the creation.

For documentation on observers, see :ref:`reference-templates`.



..  .
    ▗▄▄▖
    ▐▌ ▐▌
    ▐▛▀▘
    ▐▌


.. _glos-daml-package:

Package
*******

.. admonition:: Stub
   :class: tip

   This is a stub, documentation has yet to be written.


.. _glos-package-database:

Package Database
****************

.. admonition:: Stub
   :class: tip

   This is a stub, documentation has yet to be written.

Package Service
***************

Use the **Package Service** to obtain information about :ref:`Daml
packages<glos-daml-package>` available on the `ledger <#daml-ledger>`__. See
:ref:`package-service`.




.. _participant-node:

Participant Node
****************

The participant node is a server that provides users with consistent
programmatic access to a ledger through the `Ledger API <#ledger-api>`__. The
participant nodes handle transaction signing and validation, such that users
don't have to deal with cryptographic primitives but can trust the participant
node that the data they are observing has been properly verified to be correct.


.. _glossary-party:

Party
*****

A **party** represents a person or legal entity. Parties can `create contracts
<#create>`__ and `exercise choices <#exercise>`__.

`Signatories <#signatory>`_, `observers <#observer>`__,
`controllers <#controller>`__, and `maintainers <#maintainer>`__ all must be
parties, represented by the ``Party`` data type in Daml and determine who may
see contract data.

Parties are hosted on participant nodes and a participant node can host more
than one party. A party can be hosted on several participant nodes
simultaneously.

.. Something about how they work in the `execution engine`.


.. _glos-postconsuming-choice:

Postconsuming Choice
********************

A `choice <#choice>`__ marked **postconsuming** will not be `archived
<#active-contract-archived-contract>`__ until the end of the `exercise
<#exercise>`__ choice body.

See also :ref:`glos-choice`.


.. _glos-preconsuming-choice:

Preconsuming Choice
*******************

A `choice <#choice>`__ marked **preconsuming** will be `archived
<#active-contract-archived-contract>`__ at the start of that `exercise
<#exercise>`__.

See also :ref:`glos-choice`.

Privacy, visibility
*******************

.. admonition:: Stub
   :class: tip

   This is a stub, documentation has yet to be written.


.. _private-contract-store:

Private Contract Store
**********************

Every participant node manages its own private contract store (PCS) which
contains only contracts the participant is privy to. There is no global state or
global contract store.

Protocol
********

See :ref:`glos-canton-protocol`.


..  .
    ▗▄▄▄▖
    ▐▌ ▐▌
    ▐▌ ▐▌
    ▐▙▄▟▙▖



..  .
    ▗▄▄▖
    ▐▌ ▐▌
    ▐▛▀▚▖
    ▐▌ ▐▌

Reading From the Ledger
***********************

`Applications <#application-ledger-client-integration>`__ get information about
the `ledger <#daml-ledger>`__ by **reading** from it. You can't query the
ledger, but you can subscribe to the update stream to get the events, or the
more sophisticated State Service.


..  .
     ▗▄▄▖
    ▐▌
     ▝▀▚▖
    ▗▄▄▞▘

Sandbox
*******

**Sandbox** is a lightweight ledger implementation. In its normal mode, you can
 use it for testing.

You can also run the Sandbox connected to a PostgreSQL back end, which gives you
persistence and a more production-like experience.

See :ref:`sandbox-manual`.

Script
******

See :ref:`daml-script`.

Sequencer
*********

The sequencer is a service provided by the `sync domain <#domain>`__, used by
the `Canton protocol <#canton-protocol>`__. The sequencer forwards encrypted
addressed messages from participants and ensures that every member receives the
messages in the same order. Think about registered and sealed mail delivered
according to the postal datestamp.


.. _glos-shake:

Shake
*****

.. admonition:: Stub
   :class: tip

   This is a stub, documentation has yet to be written.

.. TODO verify if we actually need this entry or just Shake Profiling Reports is
   enough


.. _glos-shake-profiling-reports:

Shake Profiling Reports
***********************

.. admonition:: Stub
   :class: tip

   This is a stub, documentation has yet to be written.

See :ref:`glos-shake`.

Signatory
*********

A **signatory** is a `party <#party>`__ on a `contract <#contract>`__. The
signatories MUST consent to the `creation <#create>`__ of the contract by
`authorizing <#authorization-signing>`__ it: if they don't, contract creation
will fail. Once the contract is created, signatories can see the contracts and
all exercises of that contract.

For documentation on signatories, see :ref:`reference-templates`.

Signing
*******

See :ref:`glos-authorization`.

.. _stakeholder:

Stakeholder
***********

**Stakeholder** is not a term used within the Daml language, but the concept
 refers to the `signatories <#signatory>`__ and `observers <#observer>`__
 collectively. That is, it means all of the `parties <#party>`__ that are
 interested in a `contract <#contract>`__.

Standard Library
****************

The **Daml standard library** is a set of `Daml` functions, classes and more
that make developing with Daml easier.

For documentation, see :ref:`stdlib-reference-base`.

State Service
*************

Use the **State Service** to obtain a party-specific view of all
`contracts <#contract>`__ currently
`active <#active-contract-archived-contract>`__ on the
`ledger <#daml-ledger>`__. See :ref:`state-service`.

Studio
******

See :ref:`glos-daml-studio`.

Sub-transaction Privacy
***********************

Sub-transaction privacy means that participants in a transaction only
:externalref:`learn about the subset of the transaction <da-model-privacy>` they
are directly involved in, but not about any other part of the transaction. This
applies to both the content of the transaction as well as other involved
participants.


.. _glos-submitting-commands:

Submitting Commands
*******************

`Applications <#application-ledger-client-integration>`__ make changes to the
`ledger <#daml-ledger>`__ by **submitting commands**. You can't change it
directly: an application submits a command of `transactions <#transactions>`__.
The command gets evaluated by the runtime, and will only be accepted if it's
valid.

For example, a command might get rejected because the transactions aren't
`well-authorized <#authorization-signing>`__; because the contract isn't
`active <#active-contract-archived-contract>`__ (perhaps someone else archived
it); or for other reasons.

This is echoed in :ref:`Daml script <daml-script>`, where you can mock an
application by having parties submit transactions/updates to the ledger. You can
use ``submit`` or ``submitMustFail`` to express what should succeed and what
shouldn't.

Synchronization Domain
**********************

The sync domain provides total ordered, guaranteed delivery multi-cast to the
participants. This means that participant nodes communicate with each other by
sending end-to-end encrypted messages through the sync domain.

The `sequencer service <#sequencer>`__ of the sync domain orders these messages
without knowing about the content and ensures that every participant receives
the messages in the same order.

The other services of the sync domain are the `mediator <#mediator>`__ and the
`sync domain identity manager <#domain-identity-manager>`__.

Synchronization Domain Identity Manager
***************************************

The sync domain identity manager is a service provided by the
`sync domain <#domain>`__, used by the `Canton protocol <#canton-protocol>`__.
Participants join a new sync domain by registering with the sync domain identity
manager. The sync domain identity manager establishes a consistent identity
state among all participants. The sync domain identity manager only forwards
identity updates. It can not invent them.

Synchronization Technology
**************************

.. Synchronization technology.  Not 'Environment', 'Infrastructure layer', 'Messaging layer', 'Topology layer', 'Underlying <enter-any-previous-term>'

The synchronization technology is the database or blockchain that Daml uses for
synchronization, messaging, and topology. Daml runs on a range of
synchronization technologies, from centralized databases to fully distributed
deployments, and users can employ the technology that best suits their technical
and operational needs.


..  .
    ▗▄▄▄▖
      █
      █
      █

Template
********

A **template** is a blueprint for creating a `contract <#contract>`__. This is
the Daml code you write.

For full documentation on what can be in a template, see
:ref:`reference-templates`.


.. _glos-daml-compiler:

The Daml Compiler
*****************

The Daml Compiler ``damlc`` compiles :ref:`glos-daml-source-files` into
:ref:`Daml archives<glos-dar-file>`, and can run tests wriiten in
:ref:`daml-script`. It is recommended to use ``damlc`` trough :ref:`glos-dpm`.
See :ref:`howto-daml-compiler`.

Transaction
***********

A **transaction** is a single, atomic ledger update. It records the actions and
resulting contract events from successfully evaluating submitted commands, such
as creating contracts and exercising choices. All changes in a transaction are
committed together; if evaluation or validation fails, no part of the transaction
is applied. Participants receive the subset of transaction events that are
visible to them.

See :ref:`reference-updates`.


.. _trust-domain:

Trust Domain
************

A trust domain encompasses a part of the system (in particular, a Daml ledger)
operated by a single real-world entity. This subsystem may consist of one or
more physical nodes. A single physical machine is always assumed to be
controlled by exactly one real-world entity.



..  .
    ▗▖ ▗▖
    ▐▌ ▐▌
    ▐▌ ▐▌
    ▝▚▄▞▘

Update Service
**************

Use the **Update Service** to listen to changes in the
`ledger <#daml-ledger>`__, reported as a stream of
`transactions <#transactions>`__. See :ref:`update-service`.



..  .
    ▗▖  ▗▖
    ▐▌  ▐▌
    ▐▌  ▐▌
     ▝▚▞▘

Virtual Global Ledger
*********************

While every participant has their own private contract store (PCS), the
`Canton protocol <#canton-protocol>`__ guarantees that the contracts which are
stored in the PCS are well-authorized and that any change to the store is
justified, authorized, and valid. The result is that every participant only
possesses a small part of the *virtual global ledger*. All the local stores
together make up that *virtual global ledger* and they are thus synchronized.
The Canton protocol guarantees that the virtual ledger provides integrity,
privacy, transparency, and auditability. The ledger is logically global, even
though physically, it runs on segregated and isolated sync domains that are not
aware of each other.



..  .
    ▗▖ ▗▖
    ▐▌ ▐▌
    ▐▌ ▐▌
    ▐▙█▟▌

Writing To the Ledger
*********************

See :ref:`glos-submitting-commands`.


..  .
    ▗▖  ▗▖
     ▝▚▞▘
      ▐▌
    ▗▞▘▝▚▖



..  .
    ▗▖  ▗▖
     ▝▚▞▘
      ▐▌
      ▐▌



..  .
    ▗▄▄▄▄▖
       ▗▞▘
     ▗▞▘
    ▐▙▄▄▄▖
