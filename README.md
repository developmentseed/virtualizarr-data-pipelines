## virtualizarr-data-pipelines

Virtualizarr Data Pipelines is a [github template repository](https://docs.github.com/en/repositories/creating-and-managing-repositories/creating-a-repository-from-a-template) intended to help users create and manage Virtualizarr/Icechunk stores on AWS in a consistent, scalable way.

The goal is to let users leverage their expertise to focus on how to parse and
concatenate archival files without having to think too much about
building infrastructure code.

### Backfill vs Forward Processing

Virtualizarr Data Pipelines supports two complementary paths for getting files virtualized and into an Icechunk store:

- **Backfill processing** is a one time, high-throughput bulk load of a large body of
  *existing* files. It initializes
  the Icechunk store with full shape (for example, every time step covered by the existing files) and uses a partitioned Icechunk **fork and merge**
  [cooperative distributed write](https://icechunk.io/en/stable/understanding/parallel/#cooperative-distributed-writes) approach so many thousands of files can be processed in parallel with a small number of commits. It uses AWS Step Functions to orchestrate this work and is disabled by default.
- **Forward processing** is the path for processing *new production files as they
  become available*. Files are announced to an SQS queue (typically via S3/SNS
  notifications), consumed by a Lambda, appended to the `main` branch, and committed
  per batch.

A typical project uses both: run **backfill** once to load the historical archive, then
rely on **forward processing** to keep the store current as new files land.

### Getting started :rocket:
First [create your own repository from the
template](https://docs.github.com/en/repositories/creating-and-managing-repositories/creating-a-repository-from-a-template).
You'll use this repository to build and configure your own dataset specific
pipeline. We recommend the naming convention `datasetname-virtualizarr-data-pipelines`.

### Creating a processor :package:
Once you have your own repo, the first step is building your own dataset specific processor module. There is a sample
[processor.py](./lambda/virtualizarr-processor/virtualizarr_processor/processor.py) in the repo that uses an in-memory Icechunk store and a fake virtual dataset to
demonstrate how a processor works.  Replace this with your own `processor.py`
file.  Your class should follow the [VirtualizarrProcessor protocol](./lambda/virtualizarr-processor/virtualizarr_processor/typing.py).

You can specify the dependencies for your processor module in its [pyproject.toml](./lambda/virtualizarr-processor/pyproject.toml).

You should create tests for your module in the [tests](./tests) directory. There are sample fixtures for an in memory Icechunk store and some basic sample tests for the sample processor module in the template repo that you can use as a guide.

The Virtualizarr Data Pipelines CDK infrastructure will use this module to create Docker images, Lambda functions and an AWS Batch job for initializing the Icechunk store, consuming SQS messages for files and appending them to the store and running Icechunk garbage collection as well as the backfill Step Functions orchestration described below.

### Configuring the deployment :wrench:
Virtualizarr Data Pipelines uses a strongly-typed [settings module](./cdk/settings.py) that allows you to configure things like bucket names and external SNS topics used by the CDK infrastructure when you deploy it.  Many of the settings include defaults but you can also specify and override values with a `.env` file.  A [sample file](./.env.sample) is provided as an example.


### Backfill Processing :building_construction:

Backfill processes a large set of existing files in a single, highly
parallel run. Instead of appending each file to `main`, where many concurrent workers
would contend for the branch tip. It declares the store at its **full shape** up front on a dedicated `backfill` branch and then uses Icechunk's **fork and merge** model.  

1. The coordinator creates an Icechunk store with the dataset's full dimension extent for the files included in the input file inventory.
2. A coordinator splits the file inventory into partitions.  Each
   partition will be processed serially and will be written to the Icechunk
   store as a single commit.  You'll want to balance your partitioning size so you're
   making a reasonably small number of commits but not losing too much work if
   one of the jobs in your partition fails (which means all the files in that
   partition will not be committed). 
3. For the first partition, the coordinator forks a clean, committed base snapshot.  
4. For the partition the coordinator spawns a number of Lambda workers.  Each worker copies the fork and writes its set of files to a **disjoint** region of the array via
`vds.vz.to_icechunk(fork.store, region="auto")` without committing.
Region distjointness is the operator's responsibility, trying to write to the same region will result in merge failures.
5. After it has written it's files to the fork the worker copies the pickled
   fork to S3. 
6. When all the partition workers have completed, a reducer function merges all the pickled forks into **one commit for the partition** and finally `main` is fast-forwarded to the backfill tip. Because every worker writes to an independent fork and only the reducer commits, there is no tip contention and the writes-per-commit ratio is maximized.
7. Each partition is processed serially so after the first partition is
   committed a new fork is created and used by the next partition.

The pipeline is orchestrated by AWS Step Functions: an outer serial Map over partitions,
each running Fork → an inner Distributed Map of parallel worker Lambdas → Reduce, followed by a final Promote.

![Backfill](./docs/backfill-fork-merge-dark.png#gh-dark-mode-only)
![Backfill](./docs/backfill-fork-merge.png#gh-light-mode-only)

#### Backfill Processor Methods

For backfill your processor needs to implement these [VirtualizarrProcessor protocol](./lambda/virtualizarr-processor/virtualizarr_processor/typing.py)
methods:

- **initialize_backfill_store** Set up the empty Icechunk store workers will fill. Runs once at Init: it creates a backfill branch off the current main tip (staging the load to the side until the final promote), creates the array(s) at their full final shape with coordinate arrays (e.g. time) written as metadata, and commits. It must commit and leave nothing pending, since workers fork from this snapshot and a fork can only be merged if its base is a clean committed snapshot.

- **open_backfill_repo** Open the Icechunk repository and return a Repository handle. Every backfill step that touches the store (Init, Fork, Reduce, Promote) calls this to get the same `repo`.

- **process_backfill_file** Write a single file's virtual dataset into the worker's fork at via `vz.to_icechunk(store, region="auto")`. It must **not** commit.

#### Backfill Configuration

Backfill is configured through the same [settings module](./cdk/settings.py) / `.env` file as the rest of the deployment. Settings specific to backfill:

- **BACKFILL_ENABLED** (default `false`) — deploy the backfill Step Functions pipeline.
  Leave this off if you only need forward queue processing.
- **BACKFILL_PARTITION_SIZE** (default `500`) — number of files per partition. Each
  partition becomes one merged commit.
- **BACKFILL_MAX_ITEMS_PER_BATCH** (default `10`) — number of file keys processed by each worker Lambda (the inner Distributed Map's batch size). Each batch becomes one child fork.  Keep Lambda timeout limits in mind when configuring this.
- **BACKFILL_MAX_CONCURRENCY** (default `50`) — maximum number of worker Lambdas running in parallel within a partition.  Note that if you are using dependent rate limited APIs like NASA EDL use appropriate settings here to avoid service throttling.
- **ICECHUNK_BUCKET_NAME** - the name for the S3 bucket to create holding the Icechunk store.
- **ICECHUNK_REGION** - the region of the Icechunk bucket. Only needed when that
  bucket is not in the region the stack deploys into; left unset, icechunk
  resolves the region from the running handler rather than having the deploy
  region baked in.
- **BACKFILL_BUCKET_NAME** - the name of the S3 bucket to create for backfill
  artifacts: the inventory, the partition manifests and the per-run forks. S3
  bucket names are globally unique, so this has to be set to something of your
  own for a fresh deploy to succeed. The bucket is created only when
  `BACKFILL_ENABLED`.
- **BACKFILL_BUCKET** - use an existing bucket for those artifacts instead of
  creating one. It must be in the region the stack deploys into: the Step
  Functions item reader that reads partition manifests takes no region and
  assumes the stack's own. This is why the artifacts do not live in the
  Icechunk bucket, which `ICECHUNK_REGION` explicitly allows to be elsewhere.
- **DATA_BUCKET_NAME** - the source bucket workers read files from.

#### Running Backfill Processing
To start backfill processing run:
```bash
./scripts/start_backfill.sh <execution-name> <inventory-uri>
```
Where `execution-name` is a unique id to identify your Step Function run and
`inventory-uri` is an s3 path to `json` file containing an array of string keys
for the files to be processed.  Upload it to the backfill artifacts bucket
(the `BackfillBucketName` stack output): the partition Lambda reads it with a
client in the stack's own region, so an inventory in a bucket in another region
cannot be read.

A successful run deletes the `backfill` branch after promoting it, so an
existing branch means a run is still going or one failed. A new run refuses to
start over it rather than mixing its writes with the old run's. Redrive the
failed execution to finish it, or pass `--force` to discard the branch and
start again from `main`:
```bash
./scripts/start_backfill.sh --force <execution-name> <inventory-uri>
```


### Forward Processing :arrow_forward:
Forward processing handles **new production files as they become available**.
It uses an SQS queue to receive notifications about new files and control the
rate of processing.

Each message is a file to parse and write to the `main` branch, and the queue consumer
Lambda commits once per batch of files (the number of file messages sent to a single
Lambda invocation is controlled by `SQS_BATCH_SIZE`, and how long it waits to fill a
batch by `SQS_MAX_BATCHING_WINDOW_SECONDS`).

For S3 buckets where new data is continually added you can enable an [SNS topic for new data](https://docs.aws.amazon.com/AmazonS3/latest/userguide/ways-to-add-notification-config-to-bucket.html) which the Virtualizarr Data Pipelines queue can subscribe to, so files are processed as they land.  This can be configured using `SNS_TOPIC` which will automatically wire up notifications to the queue.

![Architecture](./docs/architecture-dark.png#gh-dark-mode-only)
![Architecture](./docs/architecture.png#gh-light-mode-only)

#### Forward Processor Methods

The `processor` protocol methods below drive **forward processing**:

- **initialize_session** This method takes the repository from above and returns
  a writable Icechunk session.

- **process_file** This method should take a file uri and a session and use a Virtualizarr parser to parse it and add the resulting ManifestStore or virtual dataset to the Icechunk store.

  The write is not always an append. A store declared at its full extent up
  front -- the normal state after a backfill -- already holds a row for every
  coordinate inside that extent, and a re-delivered notification is a file the
  store already carries. Appending either of those adds a second row with the
  same coordinate value, leaving the axis non-monotonic and the file stored
  twice, so they have to be written in place with `region="auto"`. Only a
  coordinate past the end of the axis is an append, and only an absent array is
  a create.

  How the choice is made is left to your implementation rather than expressed
  as extra protocol methods, because reshaping a dataset for a region write
  depends on the dataset: variables that do not carry the append dimension
  (static grid coordinates, say) have to be dropped, since `region="auto"` has
  no slice to resolve for them. The reference implementation's
  `store_append_dimension` and `write_plan` in
  [processor.py](./lambda/virtualizarr-processor/virtualizarr_processor/processor.py)
  are a worked example: read the axis the store already holds, compare this
  file's coordinate against it, and return the mode with the `to_icechunk`
  keyword arguments that go with it.

- **commit_processed_files** This method commits all the changes made during the
  session in a single commit.

- **garbage_collect** This method runs Icechunk garbage collection and snapshot
  removal for snapshots older than a given expiry time. It is shared by both
  processing modes and is invoked on the schedule set by `GARBAGE_COLLECTION_FREQUENCY`.

#### Forward Processing Configuration
- **ICECHUNK_BUCKET_NAME** - the name for the S3 bucket to create holding the Icechunk store.
- **ICECHUNK_REGION** - the region of the Icechunk bucket. Only needed when that
  bucket is not in the region the stack deploys into; left unset, icechunk
  resolves the region from the running handler rather than having the deploy
  region baked in.
- **DATA_BUCKET_NAME** - the source bucket workers read files from.
- **SNS_TOPIC** - the SNS topic ARN for the data bucket to subscribe to
  notifications for newly published files.
- **SQS_BATCH_SIZE** - the number of files that each forward processing Lambda
  execution will process at once.
- **SQS_MAX_BATCHING_WINDOW_SECONDS** (default `300`, max `300`) - how long the
  forward processing Lambda waits to fill a batch before it runs. Each batch is
  one commit, so a longer window means fewer commits, at the cost of up to this
  much ingest latency.

### Complete Workflow Sequencing :1234:
Most projects will require both backfill and forward processing to create a
complete, regularly updated Icechunk store.  To properly sequence commits
and reduce merge conflicts the optimal approach is to

1. Configure your pipeline with `BACKFILL_ENABLED` set to `True` and your Icechunk
   store initialized to the extent of the files in your inventory.
2. Configure an SNS_TOPIC and any new files published after deployment will be
   pushed to the SQS queue.  While the backfill is processing, forward processing
   is disabled and any new files will be buffered into the queue.
3. Trigger backfill processing for your inventory and monitor it's status.  When
   it is complete, set `FORWARD_QUEUE_ENABLED` to `True` and re-deploy. If you
   also turn `BACKFILL_ENABLED` off, set `STORE_EXISTS` to `True` so the
   deploy does not run the initialize Lambda against the promoted store.
4. The forward processing pipeline will now begin to pull messages from the queue
   and append them to the store.
5. Between the creation of the inventory and the SQS queue receiving SNS messages it
   is possible that new files were published to the bucket that are not included
   in the inventory or were not enqueued.  These can be manually pushed to the
   SQS queue for processing to ensure no data gaps.

### Project commands :hammer:
#### To set up the development environment
```
./scripts/setup.sh
```

#### Run tests
```
uv run pytest
```

#### Review your infrastructure before deploying
```
cp .env.sample .env
uv run --env-file .env cdk synth  # after customizing .env
```

#### Deploy the CDK infrastructure.

```
uv run --env-file .env cdk deploy
```
