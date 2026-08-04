# BFT Query Processing -- Penne Artifact 
This is the code artifact for Penne, a multi-sharded version of Pesto.

For all questions about the artifact please e-mail Daniel Lee <dhl93@cornell.edu>. For specific questions about the following topics please additionally CC:
1) Pesto: Florian Suri-Payer <fsp@cs.cornell.edu>
2) Peloton: Neil Giridharan <giridhn@berkeley.edu>
3) Postgres: Shir Cohen <sc3348@cornell.edu>
4) CockroachDB: Liam Arzola <larzola@ucsd.edu>



# Table of Contents
1. [High Level Summary](#summary)
2. [Artifact Overview](#artifact-overview)
3. [Running and Evaluating Penne](#validating)
4. [Installing Dependencies and Building Binaries](Installation.md)
5. [Setting up CloudLab](CloudlabSetup.md)
6. [Running Experiments](RunningExperiments.md)


# Summary 
This artifact contains an implementation of Penne, a multi-sharded version of Pesto, together with the baselines and experiment scripts needed to evaluate it.

Penne is a *sharded* replicated Byzantine Fault Tolerant Database offering interactive transactions over a SQL interface. Penne builds on [Pesto](https://github.com/fsuri/Pequin-Artifact), inheriting its client-driven transaction protocol, its concurrency control, and its single-round-trip common case. Penne's contribution is **horizontal scalability for query workloads**: it adds distributed query processing across shards, and replaces Pesto's Peloton-based storage layer with a purpose-built sharded query engine.

Pesto commits transactions across shards in a single round trip, but its query execution is single-shard: a query must be satisfiable entirely by one shard's data. That restriction meant only TPC-C -- whose transactions partition cleanly by warehouse -- could be sharded, while AuctionMark and Seats, which are dominated by range queries and cross-table joins, could not. Penne removes it. A query is decomposed into per-shard fragments, dispatched to the shards that own the relevant rows, and merged by a coordinator shard, so a single query can read data owned by several shards while retaining Pesto's read-set and snapshot semantics.

The prototype uses cryptographically secure hash functions and signatures for all replicas, but does not sign client requests on any of the evaluated prototype systems, as we delegate this problem to the application layer. Like Pesto, the Penne prototype can simulate Byzantine Clients failing via Stalling or Equivocation, and is robust to both. While the prototype tolerates many obvious faults such as message corruptions and duplications, it does *not* exhaustively implement defenses against arbitrary failures or data format corruptions, nor does it simulate all possible behaviors.
<!-- For example, while the prototype implements fault tolerance (safety) to leader failures during recovery, it does not include code to simulate these, nor does it implement explicit exponential timeouts to enter new views that are necessary for theoretical liveness under partial synchrony. -->

# Artifact Overview

## Systems

This repository includes prototypes for Penne, Pesto, Peloton, Peloton-HS, Peloton-Smart, Postgres, CockroachDB, and several others not used for the evaluation: Basil, Tapir, TxHotstuff, TxBFTSmart.

**Penne** is a sharded Byzantine Fault Tolerant SQL Database. It extends Pesto along two axes:

1. **Distributed query processing.** A query that cannot be answered by a single shard is decomposed into per-table fragments by a coordinator shard. The coordinator executes the fragments it owns locally, dispatches the remainder to the shards that own the corresponding rows, and merges the returned payloads into a single result. Fragments whose predicates depend on the result of another fragment (the inner side of a nested-loop join) are *deferred*: they are built by binding join-key values taken from the driving fragment's result, then routed to the shard that owns those keys. Read sets from every fragment are merged so the transaction commits under Pesto's existing concurrency control unchanged.

2. **A sharded query engine.** Penne replaces Peloton with a purpose-built execution engine (`src/store/pequinstore/sharded-query-engine`) selected at runtime via the `--use_sharded_db` flag. It implements a catalog, a SQL translator and planner, executors (sequential and index scans, joins, aggregation, order-by, limit, insert/update/delete), an MVCC row store carrying Pesto's per-version metadata (committed/prepared/purged, transaction digest, commit proof), and ordered-map secondary indexes. Joins are executed as an index nested-loop over N tables: the outer tuple's join keys are pushed into the inner table's scan predicate so the inner side becomes an index probe rather than a materialized scan.

Data placement is defined by the partitioners in `src/store/common/partitioner.cc`, one per benchmark. Each maps a row's shard key to a shard, and the same function is used by clients (to route queries), by servers (to decide key ownership), and at load time (to decide which rows a server stores). Small read-only tables are replicated to every shard instead of being partitioned.

> **[NOTE]** The prototype codebase is called "*Pequin*" (`src/store/pequinstore`), inherited from Pesto. Throughout this document and in the configuration files you will find references to Pequin and Pesto; unless a baseline is explicitly named, these refer to the Penne prototype. Penne is enabled by the `use_sharded_db` config flag -- with it disabled, the same binary runs Pesto.

**Pesto** is the BFT SQL database Penne extends, and doubles as our primary baseline. Transaction processing in Pesto is client-driven, and independent of other concurrent but non-conflicting transactions. Pesto allows queries to execute, in the common case, in a single round-trip, and in two otherwise (subject to contention). Transactions can commit across shards in just a single round trip in absence of failures, and at most two under failure. For its data store, Pesto adapts [Peloton](https://github.com/cmu-db/peloton), a full fledged open-source SQL Database based on [Postgres](https://www.postgresql.org/). Peloton is modified to use Pesto's Concurrency Control (CC) and support snapshot sourcing and materialization: 1) Peloton's native CC is removed, 2) execution is modified to keep track of Read sets, Snapshots, TableVersions, and predicates, 3) row formats include Pesto-specific meta data, and 4) writing and rolling back prepared transactions is supported. Peloton's self-driving configuration features and llvm options are removed, and several optimizations are made to its index selection and execution procedures. The codebase is (to the best of our knowledge) backwards compatible with the Basil SOSP'21 artifact -- for documentation about Basil (and its baselines) please refer to the [original document](https://github.com/fsuri/Basil_SOSP21_artifact).

We use Protobuf and TCP for networking, [ed25519](https://github.com/floodyberry/ed25519-donna) elliptic-curve digital signatures and [HMAC-SHA256](https://github.com/weidai11/cryptopp) for authentication, and [Blake3](https://github.com/BLAKE3-team/BLAKE3) for hashing.

**Peloton**. [Peloton](https://github.com/cmu-db/peloton) is a fully fledged SQL database based on [Postgres](https://www.postgresql.org/). Our unreplicated Peloton prototype adopts our non Pesto-specific optimizations, and is run in-memory on a dedicated server proxy. Clients connect to the proxy, which sequences operations within the same transaction, and executes operations from different transactions in parallel.

**Peloton-SMR** is a straw man system that modularly layers Peloton atop BFT state machine replication (SMR). We instantiate Peloton-SMR in two flavors, **Peloton-Smart** and **Peloton-HS** which, respectively, layer Peloton atop [BFT-SMaRt](https://github.com/bft-smart/library), and [HotStuff](https://github.com/hot-stuff/libhotstuff). For correctness, SMR-based designs require deterministic execution on each replica: this demands either sequential execution -- which drastically limits performance --, or implementation of sophisticated custom parallel execution engines. Pesto and Penne, in contrast, allow for optimal parallelism by design. For maximum generosity to the baselines, we opt to relax the determinism requirement for Peloton-SMR: we allow replicas to freely execute transactions in parallel, and designate a "primary" replica to respond to clients to ensure serializability. This system configuration is explicitly NOT FAULT TOLERANT, but simulates the optimal upper-bound on achievable performance. 

> **[NOTE]** The Peloton-SMR prototype *can* be operated with sequential execution (true SMR) but performance will suffer significantly (i.e. the benefit will become even larger). Pesto's and Penne's design, in contrast, is naturally parallel which drastically simplifies execution; there is no need for implementation of complex and custom deterministic parallel execution engines.


[**BFTSMaRT**](https://github.com/bft-smart/library) is an open source BFT state machine replication library implementing a full-fledged adaptation of the PBFT consensus protocol. We adopt the code-base as is, and implement an interface to Peloton using JNI.

[**HotStuff**](https://github.com/hot-stuff/libhotstuff)
We use the `libhotstuff` implementation, an open source BFT state machine replication library written by the HotStuff authors. The codebase, by default, implements no batch timer and proposes only fixed-sized batches. This is inefficient and creates tension between batch sizes: a low batch size fails to optimally amortize consensus overheads, while a high batch size may cause progress to stall; this concern is amplified by HotStuff's pipelined nature (it takes 4 batches to commit one proposal).
Inspired by BFT-Smart, we optimize libhotstuffs batching procedure to allow proposals to use flexibly sized batches: if load is low, this allows HotStuff to issue proposals nonetheless (thus avoiding stalling); if load is high, this allows HotStuff to pack more requests into a batch (up to a cap), thus avoiding waiting.

[**Postgres**](https://www.postgresql.org/) is a production grade open-source SQL database. We run two variants of Postgres: 1) unreplicated Postgres, and 2) Postgres configured with its native primary-backup support (Postgres-PB).
We mount Postgres atop tempfs to avoid disk accesses. `src/scripts/postgres_service.sh` details our parameterization. We allocate ample memory and buffer space.


[**CockroachDB**](https://www.cockroachlabs.com/) (CRDB) is a production grade distributed database. We run CRDB unreplicated, but shard the DB (using its native automatic sharding) across several nodes for performance.
CRDB performance is (according to conversations with the team) not very optimized for single server performance. It performs poorly on TPC-C for a low number of machines and, we found, incurs high volatility in its results. We thus opt to omit it from our main workload comparisions -- we compare against CRDB only for our sharding experiment. Our exact CRDB configuration is detailed at the end of section [*Running experiments*](RunningExperiments.md)
> :warning: To run CRDB please switch to branch 'CRDB'. CockroachDB on the branch 'main' is deprecated.

## Benchmarks:
We implement four benchmarks. Unlike Pesto, Penne can shard all of them: AuctionMark and Seats are dominated by range queries and cross-table joins that no single shard can answer alone, which is precisely the case Penne's distributed query processing enables.

[**TPC-C**](https://tpc.org/tpc_documents_current_versions/pdf/tpc-c_v5.11.0.pdf) simulates the business of an online e-commerce application. It consists of 5 transaction types, allowing clients to issue new orders and payments, fulfill deliveries, and query current order status and item stocks.
TPC-C exhibits high contention as most transactions read and write to the Warehouse table. TPC-C is a point read heavy workload -- many queries can therefore be satisfied using Pesto's dedicated point read protocol. It partitions cleanly by warehouse, so most transactions remain single-shard.
We configure it to use 20 warehouses, and instantiate indexes to retrieve orders by customer, as well as customers by their last name.

[**AuctionMark**](https://github.com/cmu-db/benchbase/wiki/AuctionMark) simulate an online auction sales portal. It consists of 9 transaction types, allowing clients to create and bid for items, confirm purchases, and write comments and feedback. Items are skewed by users: the majority of items are owned by a select few "heavy" sellers; the majority of sellers only manage a few items.
The workload is characterized by a high fraction of range queries and cross-table joins, but exhibit overall low contention relative to TPC-C. We partition the user tables (`useracct`, `useracct_feedback`, `useracct_item`) by user id, and the item tables (`item`, `item_bid`, `item_max_bid`, `item_purchase`, `item_comment`, `item_attribute`, `item_image`) by the *seller's* user id, co-locating an item with its seller. `region`, `category` and the global attribute tables are small and read-only, and are replicated to every shard. Because a buyer and a seller generally live on different shards, transactions such as NewPurchase and NewBid are genuinely cross-shard.

[**Seats**](https://github.com/cmu-db/benchbase/wiki/Seats) simulates an airline booking system. It consists of 6 transaction types, allowing clients to search for flights and open seats, create, update and delete reservations, as well as update customer information.
Access is distributed uniformly across customers and flights. The workload is characterized by a high fraction of range queries and cross-table joins, but, like AuctionMark, exhibits overall low contention relative to TPC-C. `reservation` and `flight` are partitioned by flight id, `customer` and `frequent_flyer` by customer id; `country`, `airport`, `airport_distance` and `airline` are replicated.

We model our AuctionMark and Seats implementation after [Benchbase](https://github.com/cmu-db/benchbase), making minor fixes for correctness. We instantiate both workloads with a "ScaleFactor" of 1.

**YCSB-Tables**. Finally, we implement a custom read-modify-write microbenchmark based on [YCSB](https://github.com/brianfrankcooper/YCSB). The database can be instantiated with a configurable amount of tables and rows; each row contains a key-value pair. Keys are unique (primary key), while values can either be random or fall within a configurable number of candidate categories.
Transactions read and/or write to a configurable number of rows; reads may optionally be conditioned on a secondary condition (e.g. value category). The access pattern to both tables and rows within tables is configurable: it may be uniformly random, or follow a YCSB-based Zipfian (coefficient configurable).


## Artifact Organization <a name="artifact"></a>

The core prototype logic of each system is located in the following folders: 
1. `src/store/pequinstore`: Contains the source code implementing the Penne and Pesto prototypes. The two share the transaction protocol and concurrency control; they differ in the storage/query layer selected by `use_sharded_db`.
2. `src/store/pelotonstore`: Contains the source code implementing the Peloton protype. Can be configured via `SMR_mode` flag to run unreplicated, with HotStuff, or with BFT-Smart.

Within `src/store/pequinstore`, the components most relevant to Penne are:
- `sharded-query-engine/`: Penne's SQL execution engine (catalog, parser adapter, translator, planner, executors, MVCC row storage, indexes). Built as part of the main `make` target; it does not require the Peloton toolchain.
- `querysync-server.cc`, `querysync-servertools.cc`: cross-shard query fanout -- fragment decomposition, dispatch to remote shards, deferred (dependent) fragment handling, and result merging.
- `table_store_interface_sharded.{h,cc}`: the adapter between Pesto's protocol layer and the sharded query engine (applying, purging and reading transaction writes).
- `concurrencycontrol.cc`: Pesto's OCC checks, unchanged by Penne but applied to the merged read set of a cross-shard query.

Data placement for every benchmark is defined in `src/store/common/partitioner.cc`.

The respective HotStuff and BFT-Smart modules are found in
3. `src/store/hotstuffstore/libhotstuff`: Contains the source code for the Hotstuff SMR module.
4. `src/store/bftsmartstore/library`: Contains the source code for the BFTSmart SMR module.

Benchmarks are located under `src/store/benchmark/async/sql`.

Networking and cryptography functionality is found in `src/lib`.

The experiment scripts to run all prototypes on CloudLab are found in `experiment-scripts`. `src/` and `src/scripts` contain additional helper scripts used to create/upload benchmark data, and pre-configure HotStuff/BFT-Smart.
Finally, `experiment-configs` contains the configs we used in our experiments; the sharded Penne configs are called out in section [*Running experiments*](RunningExperiments.md).


# Running and Evaluating Penne <a name="validating"></a>

## What this artifact lets you measure

The experiments supplied with this artifact cover three comparisons:

1. **Scaling across shards.** Penne's throughput as the number of shards increases, on AuctionMark and Seats -- workloads that Pesto cannot shard at all, because they are dominated by range queries and cross-table joins that no single shard can answer. This is the comparison Penne exists to enable.

2. **Single-shard cost of the new engine.** Penne against Pesto at one shard, to check that the sharded query engine does not give up single-shard performance to gain scalability. TPC-C is the workload to use here, since both systems can run it at any shard count.

3. **Against a sharded baseline.** Penne against CockroachDB, a production-grade sharded database that does not provide Byzantine fault tolerance.

Measured peak throughput (tx/s), from the result files under `experiment-results/Benchmarks/`:

| Workload    | Pesto, 1 shard | Pesto, 2 shards | Penne, 1 shard | Penne, 2 shards | Penne scaling |
|-------------|----------------|-----------------|----------------|-----------------|---------------|
| TPC-C       | 1774           | 2818            | 2813           | 4624            | 1.64x         |
| AuctionMark | *not shardable* | *not shardable* | 7157          | 10450           | 1.46x       |
| Seats       | *not shardable* | *not shardable* | 9405          | 14686           | 1.56x         |

On TPC-C -- the only workload both systems can run -- Penne reaches 1.59x Pesto's peak at one shard and 1.64x at two, so the sharded query engine does not trade away single-shard performance to gain scalability. AuctionMark and Seats have no Pesto column because Pesto cannot shard them at all.

All comparisons are made in the absence of failures. Section [2 - Sharding](RunningExperiments.md) documents the configs for each, and the remaining sections of [*Running experiments*](RunningExperiments.md) cover the single-shard workload comparisons against Peloton, Peloton-SMR, Postgres and CRDB, which remain available via the `use_sharded_db: false` configuration.

## Setup Overview

All our experiments were run using Cloudlab (https://www.cloudlab.us/), specifically the Cloudlab Utah cluster. To reproduce these results you will need to 1) instantiate a matching Cloudlab experiment, 2) build the prototype binaries, and 3) run the provided experiment scripts with the supplied configs. 

> :warning: Penne's sharded configurations need more machines than the single-shard Pesto experiments: 1 shard requires 6 servers, 2 shards 12, and 3 shards 18. Plan your CloudLab allocation accordingly -- see [Setting up CloudLab](CloudlabSetup.md).

You may go about 2) and 3) in two ways: You can either build and control the experiments from a local machine (easier to parse/record results & troubleshoot, but more initial installs necessary); or, you can build and control the experiments from a dedicated Cloudlab control machine, using pre-supplied disk images (faster setup out of the box, but more overhead to parse/record results and troubleshoot). Both options are outlined in this ReadMe.

The ReadMe is organized into the following high level sections. Refer to each link for detailed documentation:

1. [*Installing pre-requisites and building binaries*](Installation.md)

   To build Penne and baseline source code several dependencies must be installed. Refer to section "Installing Dependencies" for detailed instructions on how to install dependencies and compile the code. You may skip this step if you choose to use a dedicated Cloudlab "control" machine using *our* supplied fully configured disk images. Note that, if you choose to use a control machine but not use our images, you will have to follow the Installation guide too, and additionally create your own disk images. More on disk images can be found in section "Setting up Cloudlab".
   Penne's sharded query engine is compiled as part of the main build and introduces no additional external dependencies; the Peloton toolchain is still required to build the Pesto and Peloton baselines.
  

2. [*Setting up experiments on Cloudlab* ](CloudlabSetup.md)

     To re-run our experiments, you will need to instantiate a server (and client) cluster using Cloudlab. We have provided a public profile as well as public disk images that capture the configurations we used to produce our results. Section "Setting up Cloudlab" covers the necessary steps in detail. Alternatively, you may create a profile of your own and generate disk images from scratch (more work) - refer to section "Setting up Cloudlab" as well for more information. Note, that you will need to use the same Cluster (Utah) and machine types (m510) to reproduce our results.


3. [*Running experiments*](RunningExperiments.md)

     To reproduce our experiments you will need to build the code, and run the supplied experiment scripts using the supplied experiment configurations. Section "Running Experiments" includes instructions for using the experiment scripts, modifying the configurations, and parsing the output. It also documents the Penne-specific configuration parameters (`use_sharded_db`, `num_shards`, `num_groups`) and how to upload benchmark data for a sharded deployment. Peloton-HS, Peloton-Smart, and Postgres require additional configuration steps, also detailed in section "Running Experiments".
     
