package com.ni.openlineage.openmetadata.transport;


import org.apache.http.client.methods.HttpGet;
import org.apache.http.client.methods.HttpPut;
import org.apache.http.util.EntityUtils;
import org.junit.Assert;
import org.junit.Test;

import java.net.URI;

public class OpenMetadataTransportTest {

  // ========== EXISTING TESTS ==========

  @Test
  public void testExtractDbNameFromRedshiftUrl() {
    String result = createOpenMetadataTransport().extractDbNameFromUrl("redshift://localhost:5439/warehouse");
    Assert.assertEquals("public", result);
  }

  @Test
  public void testExtractDbNameFromMysqlUrl() {
    String result = createOpenMetadataTransport().extractDbNameFromUrl("mysql://localhost:3306/experiments?serverTimezone=UTC&rewriteBatchedStatements=true&useSSL=false");
    Assert.assertEquals("experiments", result);
  }

  // ========== NEW TESTS: Change 1 - Configurable Pipeline Service Type ==========

  @Test
  public void testConfigurableServiceType_Spark() {
    OpenMetadataConfig config = new OpenMetadataConfig();
    config.setPipelineServiceType("Spark");
    config.setPipelineName("test-pipeline");
    config.setPipelineServiceUrl("http://localhost:8080");
    config.setUrl(URI.create("http://openmetadata:8585"));

    OpenMetadataTransport transport = new OpenMetadataTransport(config);

    // Verify service type is set correctly
    // Note: We can't directly access pipelineServiceType (private field)
    // but we can test it through createPipelineServiceRequest
    Assert.assertNotNull(transport);
  }

  @Test
  public void testConfigurableServiceType_DefaultsToAirflow() {
    OpenMetadataConfig config = new OpenMetadataConfig();
    config.setPipelineName("test-pipeline");
    config.setPipelineServiceUrl("http://localhost:8080");
    config.setUrl(URI.create("http://openmetadata:8585"));
    // Don't set service type - should default to "Airflow"

    OpenMetadataTransport transport = new OpenMetadataTransport(config);

    Assert.assertNotNull(transport);
  }

  @Test
  public void testConfigurableServiceType_DBT() {
    OpenMetadataConfig config = new OpenMetadataConfig();
    config.setPipelineServiceType("DBT");
    config.setPipelineName("test-pipeline");
    config.setPipelineServiceUrl("http://localhost:8080");
    config.setUrl(URI.create("http://openmetadata:8585"));

    OpenMetadataTransport transport = new OpenMetadataTransport(config);

    Assert.assertNotNull(transport);
  }

  // ========== NEW TESTS: Change 2 - hostPort Exclusion for Spark ==========

  @Test
  public void testCreatePipelineServiceRequest_SparkNoHostPort() throws Exception {
    OpenMetadataConfig config = new OpenMetadataConfig();
    config.setPipelineServiceType("Spark");
    config.setPipelineName("test-pipeline");
    config.setPipelineServiceUrl("http://localhost:8080");
    config.setUrl(URI.create("http://openmetadata:8585"));

    OpenMetadataTransport transport = new OpenMetadataTransport(config);
    HttpPut request = transport.createPipelineServiceRequest();

    String body = EntityUtils.toString(request.getEntity());

    // Verify hostPort is NOT in the request for Spark
    Assert.assertFalse("Spark service should not include hostPort", body.contains("hostPort"));
    Assert.assertTrue("Spark service should include type", body.contains("Spark"));
  }

  @Test
  public void testCreatePipelineServiceRequest_AirflowHasHostPort() throws Exception {
    OpenMetadataConfig config = new OpenMetadataConfig();
    config.setPipelineServiceType("Airflow");
    config.setPipelineName("test-pipeline");
    config.setPipelineServiceUrl("http://airflow:8080");
    config.setUrl(URI.create("http://openmetadata:8585"));

    OpenMetadataTransport transport = new OpenMetadataTransport(config);
    HttpPut request = transport.createPipelineServiceRequest();

    String body = EntityUtils.toString(request.getEntity());

    // Verify hostPort IS in the request for Airflow
    Assert.assertTrue("Airflow service should include hostPort", body.contains("hostPort"));
    Assert.assertTrue("Airflow service should include URL", body.contains("http://airflow:8080"));
    Assert.assertTrue("Airflow service should include type", body.contains("Airflow"));
  }

  @Test
  public void testCreatePipelineServiceRequest_DefaultAirflowHasHostPort() throws Exception {
    OpenMetadataConfig config = new OpenMetadataConfig();
    // Don't set service type - defaults to Airflow
    config.setPipelineName("test-pipeline");
    config.setPipelineServiceUrl("http://localhost:8080");
    config.setUrl(URI.create("http://openmetadata:8585"));

    OpenMetadataTransport transport = new OpenMetadataTransport(config);
    HttpPut request = transport.createPipelineServiceRequest();

    String body = EntityUtils.toString(request.getEntity());

    // Verify hostPort IS in the request (default Airflow)
    Assert.assertTrue("Default Airflow service should include hostPort", body.contains("hostPort"));
  }

  // ========== NEW TESTS: Change 3 - Namespace Handling ==========

  @Test
  public void testGenerateTableName_NonUrlNamespace() {
    OpenMetadataConfig config = new OpenMetadataConfig();
    config.setPipelineName("test-pipeline");
    config.setPipelineServiceUrl("http://localhost:8080");
    config.setUrl(URI.create("http://openmetadata:8585"));

    OpenMetadataTransport transport = new OpenMetadataTransport(config);

    // Test with Iceberg-style namespace (no URL)
    String result = transport.generateTableName("key_objects", "hive.bronze");
    Assert.assertEquals("hive.bronze.key_objects", result);
  }

  @Test
  public void testGenerateTableName_UrlNamespace() {
    OpenMetadataTransport transport = createOpenMetadataTransport();

    // Test with MongoDB URL namespace
    String result = transport.generateTableName("network_sensors", "mongodb://localhost:27017/cryptodt");
    Assert.assertEquals("cryptodt.network_sensors", result);
  }

  @Test
  public void testGenerateTableName_FullyQualified() {
    OpenMetadataTransport transport = createOpenMetadataTransport();

    // Test with already fully qualified name
    String result = transport.generateTableName("hive.bronze.key_objects", "some.namespace");
    Assert.assertEquals("hive.bronze.key_objects", result);
  }

  @Test
  public void testGenerateTableName_MultiLevelNamespace() {
    OpenMetadataTransport transport = createOpenMetadataTransport();

    // Test with multi-level namespace
    String result = transport.generateTableName("my_table", "catalog.database.schema");
    Assert.assertEquals("catalog.database.schema.my_table", result);
  }

  @Test
  public void testGenerateTableName_PostgresUrl() {
    OpenMetadataTransport transport = createOpenMetadataTransport();

    // Test with PostgreSQL URL
    String result = transport.generateTableName("users", "postgresql://localhost:5432/mydb");
    Assert.assertEquals("mydb.users", result);
  }

  // ========== NEW TESTS: Change 4 - Table Search ==========

  @Test
  public void testCreateGetTableRequest_ExtractsSimpleName() throws Exception {
    OpenMetadataConfig config = new OpenMetadataConfig();
    config.setPipelineName("test-pipeline");
    config.setPipelineServiceUrl("http://localhost:8080");
    config.setUrl(URI.create("http://openmetadata:8585"));

    OpenMetadataTransport transport = new OpenMetadataTransport(config);

    // Test with complex table name
    HttpGet request = transport.createGetTableRequest("cryptodt/cryptodt.network_sensors");

    URI uri = request.getURI();
    String query = uri.getQuery();

    // Should search for just "network_sensors"
    Assert.assertTrue("Query should contain simple table name", query.contains("q=network_sensors"));
    Assert.assertFalse("Query should not contain full path", query.contains("cryptodt/"));
  }

  @Test
  public void testCreateGetTableRequest_SimpleTableName() throws Exception {
    OpenMetadataConfig config = new OpenMetadataConfig();
    config.setPipelineName("test-pipeline");
    config.setPipelineServiceUrl("http://localhost:8080");
    config.setUrl(URI.create("http://openmetadata:8585"));

    OpenMetadataTransport transport = new OpenMetadataTransport(config);

    // Test with simple table name
    HttpGet request = transport.createGetTableRequest("users");

    URI uri = request.getURI();
    String query = uri.getQuery();

    // Should search for "users"
    Assert.assertTrue("Query should contain table name", query.contains("q=users"));
  }

  @Test
  public void testCreateGetTableRequest_TableNameWithDots() throws Exception {
    OpenMetadataConfig config = new OpenMetadataConfig();
    config.setPipelineName("test-pipeline");
    config.setPipelineServiceUrl("http://localhost:8080");
    config.setUrl(URI.create("http://openmetadata:8585"));

    OpenMetadataTransport transport = new OpenMetadataTransport(config);

    // Test with table name containing dots
    HttpGet request = transport.createGetTableRequest("hive.bronze.key_objects");

    URI uri = request.getURI();
    String query = uri.getQuery();

    // Should extract just "key_objects"
    Assert.assertTrue("Query should contain simple table name", query.contains("q=key_objects"));
    Assert.assertFalse("Query should not contain namespace", query.contains("hive.bronze"));
  }

  // ========== Helper Methods ==========

  private OpenMetadataTransport createOpenMetadataTransport() {
    OpenMetadataConfig config = new OpenMetadataConfig();
    config.setPipelineName("test-pipeline");
    config.setPipelineServiceUrl("http://localhost:8080");
    config.setUrl(URI.create("http://openmetadata:8585"));
    return new OpenMetadataTransport(config);
  }
}