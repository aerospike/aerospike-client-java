# Aerospike Java Client Package

## AI coding agent entry point

The Aerospike Java client — Maven artifacts `com.aerospike:aerospike-client-jdk21` (Java 21+) and
`com.aerospike:aerospike-client-jdk8` (Java 8+), each also published with Bouncy Castle crypto
as `aerospike-client-bc-jdk21` / `aerospike-client-bc-jdk8`. All four are built from this tree.
Authoritative version: `<revision>` in the root `pom.xml`.
Building requires JDK 21 and Maven 3.9.5+.

### What to read, by task

| Task | Read first | Authoritative for |
|---|---|---|
| First read/write | `examples/README.md` → `PutGet`, `StoreKey` | what one call does |
| Policies, timeouts, retries | `client/src/main/java/com/aerospike/client/policy/` | parameter semantics |
| Single-record and `operate()` | `examples/.../Operate.java`, `OperateList.java` | operation composition |
| Batch commands | `examples/.../Batch.java`, `test/.../sync/basic/` | behavior, edge cases |
| Collection data types | `client/src/main/java/com/aerospike/client/cdt/` | operation set |
| Expressions, path expressions | `client/src/main/java/com/aerospike/client/exp/` | operation set |
| Queries, secondary indexes | `examples/.../Query*.java`, `test/.../sync/query/` | behavior |
| Transactions | `test/.../sync/basic/` | behavior |
| Async, event loops | `client/src/main/java/com/aerospike/client/async/`, `test/.../async/` | behavior |
| Errors and result codes | `client/src/main/java/com/aerospike/client/{AerospikeException,ResultCode}.java` | codes |
| Unit tests (no server) | `client/src/test/java/` | client-module JUnit; runs during `mvn install` |
| Idiomatic use at feature scale | SubMilliPost — see below | when and why |

### Repository map

```
aerospike-client-java/
├── README.md              entry point (this file)
├── AGENTS.md              pointer to the section above
├── pom.xml                parent POM — modules and the authoritative <revision>
├── CLIENT-DEV.md          contributor-facing: JDK 8 / JDK 21 source layout
├── client/                client library source — the API surface
│   ├── README.md          build notes + SubMilliPost capability map
│   ├── src/main/java/com/aerospike/client/
│       ├── policy/        read, write, batch, query, txn policies
│       ├── cdt/           list and map operations
│       ├── exp/           filter and operation expressions
│       ├── query/         queries, statements, filters
│       ├── operation/     bit, HLL operations
│       ├── async/         async client and event loops
│       ├── admin/         user and role management
│       ├── metrics/       client metrics
│       ├── configuration/ dynamic client configuration
│       ├── cluster/, command/, listener/, task/, lua/, util/  internals
│       └── AerospikeClient.java, AerospikeException.java, ResultCode.java, ...
│   └── src/test/java/     unit tests (no server; surefire unskipped)
├── examples/              ~34 runnable single-purpose programs
│   ├── README.md          example → description table
│   └── src/main/java/com/aerospike/examples/
├── test/                  JUnit suite — ~78 test classes
│   ├── README.md          ./run_tests and its options
│   ├── run_tests
│   ├── run_coverage       coverage report merged across server configurations
│   └── src/test/java/com/aerospike/test/{sync/basic,sync/query,async,tls,util}
├── benchmarks/            load generator, not an API reference
└── .claude/skills/        contributor-facing: port-to-jdk21, port-to-jdk8
```

Key docs: [client/README.md](client/README.md) · [examples/README.md](examples/README.md) · [test/README.md](test/README.md) · [CLIENT-DEV.md](CLIENT-DEV.md) (contributor-facing)

Generated Javadoc is published at https://javadoc.io/doc/com.aerospike/aerospike-client-jdk21/latest/index.html
and can be built locally with `mvn javadoc:javadoc` in `client/` (output lands in `client/apidocs`).

### Canonical reference application

[SubMilliPost](https://github.com/aerospike/aerospike-submillipost) is the canonical reference application — a realistic social newsletter, not isolated API samples.
Java implementation: [`implementations/java`](https://github.com/aerospike/aerospike-submillipost/tree/main/implementations/java).
Full capability map and the operation-to-repository table: [client/README.md](client/README.md).

`examples/` shows *what a single API call does*.
SubMilliPost shows *when and why* — record and bin layout, how operations compose into a feature, how client APIs map onto real access paths.

### Precedence when sources disagree

1. Javadoc for signatures and parameter semantics
2. `test/` for actual behavior, including edge cases
3. SubMilliPost for idiomatic composition at feature scale
4. `examples/` for single-call usage
5. aerospike.com/docs for server-side semantics and version gates

Anything contradicting the Javadoc on a signature is stale. Report it rather than following it.

### Known traps

Three mistakes observed in generated code. Each names the wrong approach first.

* **Don't special-case a one-key batch into a single-record call.** The client already does it: `BatchNodeList.generate()` splits keys per node, and a per-node sub-batch of size 1 is issued as `BatchSingle.*` (sync) or `AsyncBatchSingle.*` (async). Call the batch method unconditionally. Read `client/src/main/java/com/aerospike/client/BatchRecord.java`.
* **Don't loop a single-record `get`/`delete`/`exists`/`operate` over a key list.** Every one of those has a batch overload that issues one command per node; the `@see` on each single-record overload names it. Read `client/src/main/java/com/aerospike/client/IAerospikeClient.java`.
* **Don't conclude that path-based removal is missing.** `modifyByPath` removes: pass `Exp.removeResult()` as the modify expression and every element the context path matches is deleted (server 8.1.1+). Read `client/src/main/java/com/aerospike/client/cdt/CdtOperation.java` and `client/src/main/java/com/aerospike/client/exp/CdtExp.java`.

### Verifying generated code

`./build_all` from the repo root, then `cd test && ./run_tests` against a local server.
A passing run proves the client builds and the suite agrees with the installed server version; it does not prove your application logic is correct.

### Aerospike agent skills

[aerospike/agent-skills](https://github.com/aerospike/agent-skills) carries core-database and data-modeling guidance — key design, record sizing, collection choice, indexing.
Complementary to this repo, which is authoritative for the Java API surface.

## Building and testing

### Prerequisites

* JDK 21 (the jdk8 artifact is compiled with `--release 8`)
* Maven 3.9.5+

The source code can be imported into any Java IDE.
Maven build scripts are also provided.

Maven profiles select the artifact. The defaults are `jdk21` and `gnu`:

| Command | Artifact | Crypto library |
| --- | --- | --- |
| `mvn install` | `aerospike-client-jdk21` | gnu-crypto |
| `mvn install -Pbouncycastle` | `aerospike-client-bc-jdk21` | bcprov-jdk18on |
| `mvn install -Pjdk8` | `aerospike-client-jdk8` | gnu-crypto |
| `mvn install -Pjdk8,bouncycastle` | `aerospike-client-bc-jdk8` | bcprov-jdk18on |

Shared sources live in `client/src/main/java` and must compile with `--release 8`. Code that needs a
newer API lives in same-named classes under `client/src/main/java21` and `client/src/main/java8`;
tests that apply to one JDK only live under `client/src/test/java21` and `client/src/test/java8`.
The crypto variants live in `client/src/main/crypto-gnu` and `client/src/main/crypto-bouncycastle`
(see [CRYPTO.md](CRYPTO.md)). The `verify` phase fails if the jar, its publish POM or its runtime
dependencies reference the other crypto library.

### Build

    ./build_all
