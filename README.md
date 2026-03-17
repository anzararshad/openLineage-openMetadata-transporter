# openlineage-openmetadata-transporter
This is an extension for the [OpenLineage](https://github.com/OpenLineage/OpenLineage) project, providing a custom transporter for integrating OpenLineage with OpenMetadata.

Lineage collected by OpenLineage will be transmitted to OpenMetadata through APIs, including:
1. Create/update pipeline service (configurable via pipelineServiceType, defaults to Airflow).
2. Create/update pipeline.
3. Create/update lineage edge, connecting the inlet/outlet tables collected by OpenLineage to the pipeline in transport configuration. It is assumed that the table already exists in OpenMetadata, otherwise it will not be created.
4. Update custom property "lastUpdateTime" for output tables.

To use 'openMetadata' transport type with your application, you will need openlineage-spark jar and openlineage-openmetadata-transporter jar in your classpath.
Using the 'openMetadata' transport type requires adding the following spark configuration parameters:

| Parameter                                       | Definition                                                                                   | Example                     |
-------------------------------------------------|----------------------------------------------------------------------------------------------|-----------------------------
| spark.openlineage.transport.type                | The transport type used for event emit. Set to `openMetadata` to use OpenMetadata transport. | openMetadata                |
| spark.openlineage.transport.auth.type           | Authentication type when sending events to the OpenMetadata server                           | api_key                     |
| spark.openlineage.transport.auth.apiKey         | An API key to be used when sending events to the OpenMetadata server                         | abcdefghijk                 |
| spark.openlineage.transport.url                 | The url of the OpenMetadata API server where events should be reported                       | http://my-openMetadata-host |
| spark.openlineage.transport.pipelineName        | The pipeline's name. Will be created in OpenMetadata if it doesn't exist.                    | my-pipeline                 |
| spark.openlineage.transport.pipelineServiceUrl  | The pipeline service (Airflow) url.                                                          | http://my-airflow-host      |
| spark.openlineage.transport.pipelineDescription | Optional pipeline description.                                                               | This is my ETL              |
| spark.openlineage.transport.pipelineServiceType | The pipeline service type (e.g., Spark, Airflow, Flink, Dagster). Defaults to Airflow.      | Spark                       |
| spark.openlineage.transport.timeout             | Optional timeout for sending OpenLineage info in seconds. Default is 5 seconds.              | 30                          |


## Extracting lineage from JDBC queries using java instrumentation

Extracting lineage from JDBC queries running directly on JDBC connections, outside of spark context.
The project provides a java agent that intercepts the JDBC queries as they are executed, identifies the input and output tables and sends the lineage information to OpenMetadata, 
using the 'openMetadata' transport type.


To use the java agent, include the openlineage-openmetadata-transporter jar in your class path and specify the jar file as a java agent, with the relevant transport configuration added as follows:

```
-javaagent:/path/to/openlineage-openmetadata-transporter.jar=transport.pipelineServiceUrl=http://my-airflow-host,transport.auth.apiKey=myJwtToken,transport.pipelineName=my-pipeline,transport.url=http://my-openMetadata-host'
```

## Usage Examples

### Using with Airflow (Default)
```yaml
spark.openlineage.transport.type: openMetadata
spark.openlineage.transport.url: http://my-openmetadata-host
spark.openlineage.transport.pipelineName: my-pipeline
spark.openlineage.transport.pipelineServiceUrl: http://my-airflow-host
# pipelineServiceType not specified - defaults to Airflow
```

### Using with Spark
```yaml
spark.openlineage.transport.type: openMetadata
spark.openlineage.transport.url: http://my-openmetadata-host
spark.openlineage.transport.pipelineName: my-pipeline
spark.openlineage.transport.pipelineServiceUrl: http://my-spark-host
spark.openlineage.transport.pipelineServiceType: Spark
```

### Using with Other Pipeline Engines
```yaml
spark.openlineage.transport.type: openMetadata
spark.openlineage.transport.url: http://my-openmetadata-host
spark.openlineage.transport.pipelineName: my-pipeline
spark.openlineage.transport.pipelineServiceUrl: http://my-pipeline-host
spark.openlineage.transport.pipelineServiceType: Flink  # or Dagster, etc.
```

## Features

### Configurable Pipeline Service Type
The transporter supports any OpenMetadata pipeline service type (Spark, Airflow, Flink, Dagster, DBT, etc.). Simply set `pipelineServiceType` in the configuration. If not specified, it defaults to "Airflow" for backward compatibility.

### Spark Service Compatibility
When using `pipelineServiceType: Spark`, the transporter automatically adapts to OpenMetadata's Spark service schema, which differs from Airflow. The `hostPort` field is conditionally excluded for Spark services to ensure compatibility with OpenMetadata 1.11.5+.

### Enhanced Namespace Handling
The transporter now intelligently handles both URL-based and hierarchical namespaces:
- **URL namespaces**: Dynamically extracts database name from connection strings
  - Example: `mongodb://localhost:27017/mydb` → extracts "mydb"
  - Works with: MongoDB, PostgreSQL, MySQL, etc.
- **Hierarchical namespaces**: Uses namespace directly without parsing
  - Example: `hive.bronze` → used as-is for Iceberg catalogs
- **Fully qualified names**: Preserves complete table paths
  - Example: `catalog.database.table` → no modification

This enables proper lineage tracking for modern lakehouse architectures using Iceberg, Hive, and other catalogs.

## Testing

To run tests with Java 17 (recommended):
```bash
JAVA_HOME=/path/to/java17 mvn clean test
```

All features are covered by comprehensive unit tests ensuring reliability and backward compatibility.

## Links

Login to your [sonatype](https://s01.oss.sonatype.org/) account to release the version

| Type | URL     | Description                |
| :-------- | :------- | :------------------------- |
| Snapshot | [sonatype](https://s01.oss.sonatype.org/content/repositories/snapshots/io/github/natural-intelligence/openlineage-openmetadata-transporter/) | Snapshot versions |
| Release | [sonatype](https://repo.maven.apache.org/maven2/io/github/natural-intelligence/openlineage-openmetadata-transporter/) | Release versions |
| Release | [central-sonatype](https://central.sonatype.com/artifact/io.github.natural-intelligence/openlineage-openmetadata-transporter/1.11/versions) | Release versions |

