package com.wikimedia;

import com.launchdarkly.eventsource.EventSource;
import okhttp3.OkHttpClient;
import okhttp3.Request;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;

import com.launchdarkly.eventsource.EventHandler;
import java.net.URI;
import java.util.Properties;
import java.util.concurrent.TimeUnit;

public class WikimediaChangesProducer {
    public static void main(String[] args) throws InterruptedException {
        // create Producer Properties
        Properties properties = new Properties();
        properties.setProperty(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "127.0.0.1:9092");
        properties.setProperty(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        properties.setProperty(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());

// create the Producer
        KafkaProducer<String, String> producer = new KafkaProducer<>(properties);

        String topic = "wikimedia";

// create event handler
        EventHandler eventHandler = new WikimediaChangeHandler(producer, topic);

        String url = "https://stream.wikimedia.org/v2/stream/recentchange";

// add User-Agent to avoid 403 Forbidden
        OkHttpClient client = new OkHttpClient.Builder()
                .addInterceptor(chain -> {
                    Request request = chain.request()
                            .newBuilder()
                            .header("User-Agent", "KafkaProducerApp/1.0")
                            .build();

                    return chain.proceed(request);
                })
                .build();

// build event source
        EventSource.Builder builder =
                new EventSource.Builder(eventHandler, URI.create(url))
                        .client(client);

        EventSource eventSource = builder.build();

// start EventSource in another thread
        eventSource.start();

// keep program running for 10 minutes
        TimeUnit.MINUTES.sleep(10);

// close everything
        eventSource.close();
        producer.close();




    }
}