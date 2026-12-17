Client Development Guide
========================

JDK 8 and JDK 21 From One Tree
------------------------------

One source tree builds all four published jars. Build with JDK 21; the `jdk8` profile
compiles with `--release 8`.

    mvn install                         # aerospike-client-jdk21     (gnu-crypto)
    mvn install -Pbouncycastle          # aerospike-client-bc-jdk21  (bcprov-jdk18on)
    mvn install -Pjdk8                  # aerospike-client-jdk8      (gnu-crypto)
    mvn install -Pjdk8,bouncycastle     # aerospike-client-bc-jdk8   (bcprov-jdk18on)

Source folders in `client/`:

| Folder | Contents |
| --- | --- |
| `src/main/java` | Shared code. Java 8 language and API only. |
| `src/main/java21`, `src/main/java8` | Same-named internal classes for JDK-specific code (sync command threads, hex formatting, float16 conversion, DNS resolver), added by the `jdk21` (default) or `jdk8` profile. |
| `src/main/crypto-gnu`, `src/main/crypto-bouncycastle` | `Crypto.java` for each crypto library, added by the `gnu` (default) or `bouncycastle` profile. |
| `src/test/java` | Shared unit tests. |
| `src/test/java21`, `src/test/java8`, `src/test/resources-java21`, `src/test/resources-java8` | Unit tests and test resources for one JDK only. |

`benchmarks/src/main/java21` and `benchmarks/src/main/java8` work the same way. The `test`,
`examples` and `benchmarks` modules depend on the client artifact of the selected profile and
compile at its level. Pass the same profiles to every Maven command, including `cd test && mvn test`.

The jdk8 publish POMs are derived at build time from `client/deploy-resources/*_pom.xml` into
`client/target/deploy-resources/`. The `verify` phase fails if the jar, its publish POM or its
runtime dependencies reference the other crypto library.

To run the client unit tests of the jdk8 artifact on a JDK 8 runtime, run Maven itself on JDK 8:

    JAVA_HOME=<jdk8 home> mvn install -Pjdk8 -pl client

AI-Assisted Branch Porting
--------------------------

This repository maintains two main staging branches:

* **stage** — targets Java 21
* **stage-jdk8** — targets Java 8

Custom skills are provided for [Claude Code](https://claude.ai/claude-code) and
[Cursor](https://cursor.com) to automate porting changes between these branches,
including Java version-specific code adaptations.

### Claude Code

Use the slash commands in the Claude Code CLI or IDE extension:

    /port-to-jdk8 <source-branch>

Ports commits from a `stage`-based branch to a new branch based on `stage-jdk8`.
The target branch is named `<source-branch>_jdk8`.

    /port-to-jdk21 <source-branch>

Ports commits from a `stage-jdk8`-based branch to a new branch based on `stage`.
The target branch is named by removing the `_jdk8` suffix (or appending `_jdk21`
if no suffix is present).

### Cursor

Open the Cursor chat or agent panel and type:

    /port-to-jdk8

or

    /port-to-jdk21

then provide the source branch name when prompted.

### What the skills do

1. Cherry-pick commits from the source branch onto the correct base.
2. Adapt Java language features (records, switch expressions, pattern matching,
   `var`, text blocks) and API calls (`List.of()` vs `Arrays.asList()`,
   `isBlank()` vs `trim().isEmpty()`, etc.) for the target Java version.
3. Handle project-specific differences (artifact names, pom.xml settings,
   methods that only exist on one branch).
4. Run `mvn clean install` to verify the build.
