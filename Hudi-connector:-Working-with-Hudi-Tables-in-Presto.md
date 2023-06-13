### Overview

The Hudi connector in Presto allows seamless integration between Presto and **Apache [Hudi](https://hudi.apache.org/docs/overview/)**, enabling the querying of Hudi tables synced to Hive metastore (HMS) using Presto's SQL interface. This combination offers the benefits of fast and interactive analytics on large-scale, high-velocity data stored in Hudi. The connector uses the metastore only to track partition locations. It makes use of the underlying Hudi filesystem and input formats to list data files. 

### Requirements

To use the Hudi connector with Presto, the following requirements must be met: 

- Ensuring that the Presto coordinator and workers have network access to the distributed object storage with read privileges.

- Ensuring that the Presto coordinator has network access to a Hive Metastore (HMS) via thrift protocol.

### Configuration

We have setup a developer edition of the **Watsonx.data** that comes with the following services configured: 

- Minio server with S3 API compatible buckets to store our data files.
- Hive Metastore(HMS) with an exposed thrift URI which serves as the central metadata repository for Hudi tables.
- Presto server having access to both the running Minio server and the active HMS.

Let us configure a catalog in Presto to work with the Hudi connector. We will create a `hudi.properties` file inside `/opt/presto/etc/catalog` directory in our presto container keeping in mind the requirements mentioned above.

```
# hudi.properties
connector.name=hudi

# HMS' thrift URI
hive.metastore.uri=thrift://ibm-lh-hive-metastore:9083

# properties to enable connection to MINIO bucket 
hive.s3.ssl.enabled=true
hive.s3.path-style-access=true
hive.s3.endpoint=http://ibm-lh-minio-svc:9000
hive.s3.aws-access-key=***INSERT YOUR ACCESS KEY***
hive.s3.aws-secret-key=***INSERT YOUR SECRET KEY***

# properties to enable TLS connection to HMS 
hive.metastore.thrift.client.tls.enabled=true
hive.metastore.thrift.client.tls.truststore.path=/mnt/infra/tls/lh-ssl-ts.jks
hive.metastore.thrift.client.tls.truststore.password=9700c3ca74b3e89e774f4ec0
hive.metastore.thrift.client.tls.keystore.path=/opt/presto/presto-keystore.jks
hive.metastore.thrift.client.tls.keystore.password=9700c3ca74b3e89e774f4ec0
```

Once the catalog has been configured, we need to restart the presto server. 

```
cd /opt/presto/bin

./launcher restart

# We can verify the server running status looking at the presto logs
tail -f /var/presto/data/var/logs/server.log
```

***

### SQL Support

We will be using a Hudi COW (Copy On Write) data, `customer_cow` for our example. It can found here: [customer_cow_hudi_sample](https://ibm.box.com/s/7c6aqkbgr7fcyzc4e6jgwe3uusgbx05b)

Let us start by uploading our `customer_cow` data to a Minio bucket. To do so we will copy the files to the container running the Minio server and then upload it to a bucket.

```
docker cp customer_cow CONTAINER_ID:/customer_cow

# Execute your MINIO container
docker exec -it CONTAINER_ID bash

# Use mc (minio client) to move the data into your bucket
mc mv --recursive customer_cow/ <alias>/<bucket_name>

# Verify if the directory exists in your bucket
mc ls <alias>/<bucket_name>
```


Next, Let us create a Hudi table from the data in our bucket while storing the metadata in HMS. We will be using Hive CLI (apache-hive-4.0.0-alpha-2) to do so. Let us download the Hive TAR and configure it to run inside the container running Hive Metastore.

```
# Get into a shell inside HMS container
docker exec -it CONTAINER_ID bash

# Get Hive TAR
wget https://dlcdn.apache.org/hive/hive-4.0.0-alpha-2/apache-hive-4.0.0-alpha-2-bin.tar.gz

# Untar 
tar -xvf apache-hive-4.0.0-alpha-2-bin.tar.gz

# Set HIVE_HOME and HADOOP_HOME
export HIVE_HOME=/opt/apache-hive-4.0.0-alpha-2-bin
export HADOOP_HOME=/opt/hadoop

# Set JAVA_HOME
export JAVA_HOME=/path/to/jdk/
```

Additionally, we have to copy the config file from `/opt/hms/conf/metastore-site.xml` to `/opt/hive/conf/hive-site.xml`

```
vim /opt/hms/conf/metastore-site.xml

# Copy the properties

vim /opt/hive/conf/hive-site.xml
# Paste it here
```

Also, we need to set additional properties for s3 compatibility in hive-site.xml.

```
<property>
    <name>fs.s3a.impl</name>
    <value>org.apache.hadoop.fs.s3a.S3AFileSystem</value>
</property>
<property>
    <name>fs.s3a.endpoint</name>
    <value>ibm-lh-minio-svc:9000</value>
</property>
<property>
    <name>fs.s3a.path.style.access</name>
    <value>true</value>
</property>
<property>
  <name>fs.s3a.access.key</name>
  <value>accessKey</value>
</property>
<property>
  <name>fs.s3a.secret.key</name>
  <value>secretKey</value>
</property>
<property>
    <name>fs.s3a.connection.ssl.enabled</name>
    <value>false</value>
</property>
```

And, we need to place the following dependency JARS in `/opt/hive/lib` (use the appropriate versions)

- `hudi-hadoop-mr-bundle`
- `hadoop-aws`
- `aws-sdk-for-java-bundle`

Lastly, Starting from Hive 4, Beeline is the default CLI on running the Hive executable. We will change it to run the Hive CLI. To do so: 

```
# Inside the HMS Container
cd /opt/hive/bin

# Open the Hive executable script
vim hive

# Change this property to false
USE_BEELINE_FOR_HIVE_CLI=false
```

That's it, we are all set to create our table using Hive CLI. Make sure to use the `--hiveconf` flag to connect hive to our running Hive Metastore.

```
# Ready to run Hive CLI
./hive --hiveconf hive.metastore.uris=thrift://ibm-lh-hive-metastore:9083

> hive
```

Now to create the table, we can use this SQL statement and Hive will create a Hudi table while storing the metadata in HMS.

```
CREATE EXTERNAL TABLE `hudi_customer_cow`(
  `_hoodie_commit_time` string,
  `_hoodie_commit_seqno` string,
  `_hoodie_record_key` string,
  `_hoodie_partition_path` string,
  `_hoodie_file_name` string,
  `custkey` string,
  `name` string,
  `address` string,
  `nationkey` string,
  `phone` string,
  `acctbal` string ,
  `mktsegment` string,
  `comment` string)
ROW FORMAT SERDE
  'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
STORED AS INPUTFORMAT
  'org.apache.hudi.hadoop.HoodieParquetInputFormat'
OUTPUTFORMAT
  'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
LOCATION
  's3a://<bucket-name>/customer_cow';
```

Done. We have a HUDI table created whose meta data is in HMS and the data files are in Minio Bucket. We are ready to run our queries from the Presto SQL Interface. Let's run some queries!

***

### Example Queries

`SHOW CATALOGS`

Let's run the presto-cli using the `hudi` catalog and see if it exists.

![show_catalogs](https://github.ibm.com/lakehouse/lh-engine-dev/blob/72db6d290a5ced8037d9b9bd8ab2b548c41bb981/images/Hudi%20Testing/show_catalogs.png)

`SHOW SCHEMAS`

Now let's take a look at all the schemas that are present in the `hudi` catalog.

![show schemas;](https://github.ibm.com/lakehouse/lh-engine-dev/blob/6bc57dd5ae72dd7250479375412118d72b6da283/images/Hudi%20Testing/show_schemas.png)

`SHOW TABLES`

Alright, we can see our Hudi Table.

![show_tables](https://github.ibm.com/lakehouse/lh-engine-dev/blob/f11f97cd9f57d0e18b8379e931370f2d55fc5ac7/images/Hudi%20Testing/show_tables.png)

```
SELECT *
FROM hudi_customer_cow
LIMIT 20
```

And here it is! Data fetched from Minio bucket while using HMS for Metadata. The Presto Hudi connector in action.

![select_star](https://github.ibm.com/lakehouse/lh-engine-dev/blob/f11f97cd9f57d0e18b8379e931370f2d55fc5ac7/images/Hudi%20Testing/select_star.png)

```
SELECT name, comment, phone 
FROM hudi_customer_cow 
LIMIT 10;
```

We can run some other complex SQL queries.

![select_name](https://github.ibm.com/lakehouse/lh-engine-dev/blob/f11f97cd9f57d0e18b8379e931370f2d55fc5ac7/images/Hudi%20Testing/select_name.png) 


***

### Limitation

Presto operates in a read-only manner with the Hudi connector, meaning it can query data but cannot directly perform write operations or manage data consistency. Data modifications and consistency management should be done through Hudi-specific tools and workflows.

Connector does not support DDL or DML SQL Statements.

![limitations](https://github.ibm.com/lakehouse/lh-engine-dev/blob/a2b943d88def10b6601e314537e3f6243392d2c8/images/Hudi%20Testing/limitation.png)

***

