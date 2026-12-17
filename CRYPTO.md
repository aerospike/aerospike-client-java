GNU Crypto vs Bouncy Castle
---------------------------

A RipeMD-160 hash is performed on every key sent to an Aerospike Server.
AerospikeClient uses GNU Crypto's RipeMD-160 hash algorithm by default due to 
its superior performance over Bouncy Castle's algorithm.  The overall
AerospikeClient performance difference is much less noticeable because the hash
is only one of many factors that determine performance.

GNU Crypto uses a GPL based license with a "library exception" which permits its
use as a library in conjunction with non-Free software
(See [GNU Crypto License](http://www.gnu.org/software/gnu-crypto)).
Even with this explicit exception, some organizations still choose to ban applications
that link with the GNU Crypto library
(See [APACHE](https://www.apache.org/legal/resolved.html#category-x)).

AerospikeClient can now be configured to use either GNU Crypto or Bouncy Castle.
Bouncy Castle uses a MIT based license.

The crypto library is selected with a Maven profile. Each variant has its own
source folder holding `com/aerospike/client/util/Crypto.java`, and the profile
adds that folder to the build and declares only its own library:

| Profile | Source folder | Dependency | Jar |
| --- | --- | --- | --- |
| `gnu` (default) | `client/src/main/crypto-gnu` | `org.gnu:gnu-crypto` | `aerospike-client-jdk{8,21}-<version>.jar` |
| `bouncycastle` | `client/src/main/crypto-bouncycastle` | `org.bouncycastle:bcprov-jdk18on` | `aerospike-client-bc-jdk{8,21}-<version>.jar` |

Usage:

    mvn install                    # gnu
    mvn install -Pbouncycastle     # bouncycastle

Pass the same profile to every later Maven command that should use it (for
example `cd test && mvn test -Pbouncycastle -DskipTests=false`).
