package com.wikimedia;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import org.apache.http.HttpHost;
import org.apache.http.auth.AuthScope;
import org.apache.http.auth.UsernamePasswordCredentials;
import org.apache.http.client.CredentialsProvider;
import org.apache.http.impl.client.BasicCredentialsProvider;
import org.apache.http.impl.client.DefaultConnectionKeepAliveStrategy;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.config.SaslConfigs;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.opensearch.action.bulk.BulkRequest;
import org.opensearch.action.bulk.BulkResponse;
import org.opensearch.action.index.IndexRequest;
import org.opensearch.action.index.IndexResponse;
import org.opensearch.client.OpenSearchClient;
import org.opensearch.client.RequestOptions;
import org.opensearch.client.RestClient;
import org.opensearch.client.RestHighLevelClient;
import org.opensearch.client.indices.CreateIndexRequest;
import org.opensearch.client.indices.GetIndexRequest;
import org.opensearch.common.xcontent.XContentType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.net.URI;
import java.time.Duration;
import java.util.Collections;
import java.util.Properties;

public class OpenSearchConsumer {

    public static RestHighLevelClient createOpenSearchClient() {
        String connString = "http://localhost:9200";
//        String connString = "https://c9p5mwld41:45zeygn9hy@kafka-course-2322630105.eu-west-1.bonsaisearch.net:443";

        // we build a URI from the connection string
        RestHighLevelClient restHighLevelClient;
        URI connUri = URI.create(connString);
        // extract login information if it exists
        String userInfo = connUri.getUserInfo();

        if (userInfo == null) {
            // REST client without security
            restHighLevelClient = new RestHighLevelClient(RestClient.builder(new HttpHost(connUri.getHost(), connUri.getPort(), "http")));

        } else {
            // REST client with security
            String[] auth = userInfo.split(":");

            CredentialsProvider cp = new BasicCredentialsProvider();
            cp.setCredentials(AuthScope.ANY, new UsernamePasswordCredentials(auth[0], auth[1]));

            restHighLevelClient = new RestHighLevelClient(
                    RestClient.builder(new HttpHost(connUri.getHost(), connUri.getPort(), connUri.getScheme()))
                            .setHttpClientConfigCallback(
                                    httpAsyncClientBuilder -> httpAsyncClientBuilder.setDefaultCredentialsProvider(cp)
                                            .setKeepAliveStrategy(new DefaultConnectionKeepAliveStrategy())));


        }

        return restHighLevelClient;
    }

    private static KafkaConsumer<String, String> createKafkaConsumer(){

        String groupId = "consumer-opensearch";

        Properties properties = new Properties();
        properties.setProperty(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, "127.0.0.1:9092");
        properties.setProperty(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        properties.setProperty(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        properties.setProperty(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        properties.setProperty(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "latest");
        properties.setProperty(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");

        return new KafkaConsumer<>(properties);

    }
    public static String sanitize(String json) {
        JsonObject obj = JsonParser.parseString(json).getAsJsonObject();

        // remove null log_params
        if (obj.has("log_params") && obj.get("log_params").isJsonNull()) {
            obj.remove("log_params");
        }

        return obj.toString();
    }
    public static void main(String[] args) throws IOException {

        Logger log = LoggerFactory.getLogger(OpenSearchConsumer.class.getSimpleName());
        RestHighLevelClient opensearchClient= createOpenSearchClient();

        KafkaConsumer<String,String> consumer= createKafkaConsumer();
        final Thread mainThread = Thread.currentThread();
        Runtime.getRuntime().addShutdownHook(new Thread() {
            public void run() {
                log.info("Detected a shutdown, let's exit by calling consumer.wakeup()...");
                consumer.wakeup();

                // join the main thread to allow the execution of the code in the main thread
                try {
                    mainThread.join();
                } catch (InterruptedException e) {
                    e.printStackTrace();
                }
            }
        });
        try {

            // 1. Create index if needed
            boolean indexExists =
                    opensearchClient.indices().exists(
                            new GetIndexRequest("wikimedia"),
                            RequestOptions.DEFAULT
                    );

            if (!indexExists) {
                opensearchClient.indices().create(
                        new CreateIndexRequest("wikimedia"),
                        RequestOptions.DEFAULT
                );
                log.info("Index created");
            } else {
                log.info("Index exists");
            }

            // 2. Subscribe AFTER setup
            consumer.subscribe(Collections.singleton("wikimedia"));

            // 3. Main loop
            while (true) {

                ConsumerRecords<String, String> records =
                        consumer.poll(Duration.ofMillis(3000));

                log.info("Received {} records", records.count());
                BulkRequest bulk = new BulkRequest();

                for (ConsumerRecord<String, String> record : records) {

                    String cleanedJson = sanitize(record.value());

                    IndexRequest request = new IndexRequest("wikimedia")
                            .source(cleanedJson, XContentType.JSON);
                    bulk.add(request);

                    //opensearchClient.index(request, RequestOptions.DEFAULT);
                }

                if(bulk.numberOfActions()>0){
                    BulkResponse responseBulk= opensearchClient.bulk(bulk,RequestOptions.DEFAULT);
                    log.info(" Bulk inserted " +responseBulk.getItems().length);
                }
                try {
                    Thread.sleep(1000);
                }catch (InterruptedException e){
                    e.printStackTrace();
                }
                consumer.commitSync();
                log.info("offsets have been committed");


            }



        } catch (WakeupException e) {
            log.info("Shutdown signal received");

        } catch (Exception e) {
            log.error("Unexpected error", e);

        } finally {
            consumer.close();
            opensearchClient.close();
            log.info("Closed cleanly");
        }
    }
}