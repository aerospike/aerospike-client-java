Aerospike Java Client Examples
==============================

This project contains source code examples using the Aerospike Java Client.

Example | Description | Link 
--- | --- | --- 
ServerInfo          | Use Aerospike info protocol to query a server node for statistics.                   | [View](src/main/java/com/aerospike/examples/ServerInfo.java)
PutGet              | Write and read a record.                                                             | [View](src/main/java/com/aerospike/examples/PutGet.java)
Replace             | Write bins using the replace option.                                                 | [View](src/main/java/com/aerospike/examples/Replace.java)
Add                 | Perform a server integer add.                                                        | [View](src/main/java/com/aerospike/examples/Add.java)
Append              | Perform a server string append.                                                      | [View](src/main/java/com/aerospike/examples/Append.java)
Prepend             | Perform a server string prepend.                                                     | [View](src/main/java/com/aerospike/examples/Prepend.java)
Batch               | Perform multiple record read commands in a single batch.                             | [View](src/main/java/com/aerospike/examples/Batch.java)
Generation          | Use record generation to ensure that a record has not changed since the last read.   | [View](src/main/java/com/aerospike/examples/Generation.java)
Expire              | Set the record expiration.                                                           | [View](src/main/java/com/aerospike/examples/Expire.java)
Touch               | Extend the life of records ready to expire.                                          | [View](src/main/java/com/aerospike/examples/Touch.java)
StoreKey            | Store user key on server using WritePolicy.sendKey option.                           | [View](src/main/java/com/aerospike/examples/StoreKey.java)
DeleteBin           | Delete a bin in a record.                                                            | [View](src/main/java/com/aerospike/examples/DeleteBin.java)
ListMap             | Write and read records containing combinations of list and map bins.                 | [View](src/main/java/com/aerospike/examples/ListMap.java)
Operate             | Perform multiple operations on a single record in one database command.              | [View](src/main/java/com/aerospike/examples/Operate.java)
OperateList         | Perform multiple list operations on a single record in one database command.         | [View](src/main/java/com/aerospike/examples/OperateList.java)
ScanParallel        | Scan all records in a namespace/set by querying server nodes in parallel.            | [View](src/main/java/com/aerospike/examples/ScanParallel.java)
ScanSeries          | Scan all records in a namespace/set by querying server nodes in series.              | [View](src/main/java/com/aerospike/examples/ScanSeries.java)
UserDefinedFunction | Call UDFs on the server.                                                             | [View](src/main/java/com/aerospike/examples/UserDefinedFunction.java)
QueryInteger        | Query bins using an integer index.                                                   | [View](src/main/java/com/aerospike/examples/QueryInteger.java)
QueryString         | Query bins using a string index.                                                     | [View](src/main/java/com/aerospike/examples/QueryString.java)
QueryFilter         | Query on a secondary index with a filter, and apply an additional filter in a UDF.   | [View](src/main/java/com/aerospike/examples/QueryFilter.java)
QuerySum            | Query records and calculate sum using a user-defined aggregation function.           | [View](src/main/java/com/aerospike/examples/QuerySum.java)
QueryAverage        | Query records and calculate average using a user-defined aggregation function.       | [View](src/main/java/com/aerospike/examples/QueryAverage.java)
QueryCollection     | Query records using a map index.                                                     | [View](src/main/java/com/aerospike/examples/QueryCollection.java)
QueryRegion         | Perform region/radius queries using a Geo index.                                     | [View](src/main/java/com/aerospike/examples/QueryRegion.java)
QueryRegionFilter   | Perform region query using a Geo index with an aggregation filter.                   | [View](src/main/java/com/aerospike/examples/QueryRegionFilter.java)
QueryGeoCollection  | Perform region queries using a Geo index on a collection.                            | [View](src/main/java/com/aerospike/examples/QueryGeoCollection.java)
QueryExecute        | Run a UDF on records matching the query filter.                                      | [View](src/main/java/com/aerospike/examples/QueryExecute.java)
QueryTopK           | Return the highest or lowest ranked records from a query.                            | [View](src/main/java/com/aerospike/examples/QueryTopK.java)
QueryVectorTopK     | Return the records nearest to a query vector among those matching an index filter.   | [View](src/main/java/com/aerospike/examples/QueryVectorTopK.java)
AsyncPutGet         | Write and read a record in asynchronous mode.                                        | [View](src/main/java/com/aerospike/examples/AsyncPutGet.java)
AsyncBatch          | Perform multiple read commands in a single batch in asynchronous mode.               | [View](src/main/java/com/aerospike/examples/AsyncBatch.java)
AsyncQuery          | Query records in asynchronous mode.                                                  | [View](src/main/java/com/aerospike/examples/AsyncQuery.java)
AsyncScan           | Scan all records in a namespace or set in series in asynchronous mode.               | [View](src/main/java/com/aerospike/examples/AsyncScan.java)
AsyncUserDefinedFunction | Call UDFs on the server in asynchronous mode.                                   | [View](src/main/java/com/aerospike/examples/AsyncUserDefinedFunction.java)

#### Build

The source code can be imported into your IDE and/or built using Maven.

    mvn package

#### Run Scripts

There are two scripts to run example code:

Script | Description
------ | -----------
run_examples_swing | Run examples with a graphical user interface.
run_examples | Run examples on the command line.

#### Usage

```bash
$ ./run_examples -u

usage: com.aerospike.examples.Main [<options>] all|(<example1> <example2> ...)
options:
-d,--debug                          Run in debug mode.
-g,--gui                            Invoke GUI to selectively run tests.
-h,--host <arg>                     List of seed hosts in format:
                                    hostname1[:tlsname][:port1],...
                                    The tlsname is only used when connecting with a secure TLS
                                    enabled server. If the port is not specified, the default port
                                    is used.
                                    IPv6 addresses must be enclosed in square brackets.
                                    Default: localhost
                                    Examples:
                                    host1
                                    host1:3000,host2:3000
                                    192.168.1.10:cert1:3000,[2001::1111]:cert2:3000
-n,--namespace <arg>                Namespace (default: test)
-netty                              Use Netty NIO event loops for async examples
-nettyEpoll                         Use Netty epoll event loops for async examples (Linux only)
-P,--password <arg>                 Password
-p,--port <arg>                     Server default port (default: 3000)
   --report <arg>                   Write JUnit XML example report to the given path
-s,--set <arg>                      Set name. Use 'empty' for empty set (default: demoset)
-te,--tlsEncryptOnly                Enable TLS encryption and disable TLS certificate validation
-tls,--tlsEnable                    Use TLS/SSL sockets
-tlsCiphers,--tlsCipherSuite <arg>  Allow TLS cipher suites
                                    Values:  cipher names defined by JVM separated by comma
                                    Default: null (default cipher list provided by JVM)
-tp,--tlsProtocols <arg>            Allow TLS protocols
                                    Values:  TLSv1,TLSv1.1,TLSv1.2 separated by comma
                                    Default: TLSv1.2
-tr,--tlsRevoke <arg>               Revoke certificates identified by their serial number
                                    Values:  serial numbers separated by comma
                                    Default: null (Do not revoke certificates)
-U,--user <arg>                     User name
-u,--usage                          Print usage.
```

#### Usage Examples

    ./run_examples -h localhost -p 3000 -n test -s demoset all
    ./run_examples -h localhost -p 3000 -n test -s demoset ServerInfo PutGet Generation
    ./run_examples -g -h localhost -p 3000 -n test -s demoset

#### CI Reporting

Write a JUnit XML report that can be published by CI:

    ./run_examples all -h localhost -p 3000 -n test --report target/example-reports/TEST-examples.xml

CI treats server-gated examples as skipped rather than failed. On the current PR matrix,
`PathExpression` is skipped on server versions older than `8.1.2`, and `Transaction` /
`AsyncTransaction` are skipped unless the target namespace is configured for strong consistency.

#### TLS Example

    java -Djavax.net.ssl.trustStore=TrustStorePath -Djavax.net.ssl.trustStorePassword=TrustStorePassword -jar target/aerospike-examples-*-jar-with-dependencies.jar -h "hostname:tlsname:tlsport" -tlsEnable PutGet
