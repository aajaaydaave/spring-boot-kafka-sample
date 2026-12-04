package com.example.springbootkafkasample;

import java.util.Map;

import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.IntegerSerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.support.converter.RecordMessageConverter;
import org.springframework.kafka.support.serializer.JsonSerializer;

import com.example.springbootkafkasample.Message;

@Configuration
@EnableKafka
@EnableConfigurationProperties(KafkaProperties.class)
public class KafkaConfig {

    @Autowired
    private KafkaProperties properties;

    @Autowired
    private ObjectProvider<RecordMessageConverter> messageConverterProvider;

    @Bean
    public KafkaTemplate<Integer, String> simpleKafkaTemplate(ProducerFactory<Integer, String> simpleProducerFactory) {
        KafkaTemplate<Integer, String> kafkaTemplate = new KafkaTemplate<>(simpleProducerFactory);
        RecordMessageConverter messageConverter = messageConverterProvider.getIfUnique();
        if (messageConverter != null) {
            kafkaTemplate.setMessageConverter(messageConverter);
        }
        return kafkaTemplate;
    }

    @Bean
    public ProducerFactory<Integer, String> simpleProducerFactory() {
        Map<String, Object> producerProperties = this.properties.buildProducerProperties();
        producerProperties.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, IntegerSerializer.class.getName());
        producerProperties.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        DefaultKafkaProducerFactory<Integer, String> factory = new DefaultKafkaProducerFactory<>(producerProperties);
        String transactionIdPrefix = this.properties.getProducer().getTransactionIdPrefix();
        if (transactionIdPrefix != null) {
            factory.setTransactionIdPrefix(transactionIdPrefix);
        }
        return factory;
    }

    @Bean
    public KafkaTemplate<String, Message> jsonKafkaTemplate(ProducerFactory<String, Message> jsonProducerFactory) {
        KafkaTemplate<String, Message> kafkaTemplate = new KafkaTemplate<>(jsonProducerFactory);
        RecordMessageConverter messageConverter = messageConverterProvider.getIfUnique();
        if (messageConverter != null) {
            kafkaTemplate.setMessageConverter(messageConverter);
        }
        return kafkaTemplate;
    }

    @Bean
    public ProducerFactory<String, Message> jsonProducerFactory() {
        Map<String, Object> producerProperties = this.properties.buildProducerProperties();
        producerProperties.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        producerProperties.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JsonSerializer.class.getName());
        DefaultKafkaProducerFactory<String, Message> factory = new DefaultKafkaProducerFactory<>(producerProperties);
        String transactionIdPrefix = this.properties.getProducer().getTransactionIdPrefix();
        if (transactionIdPrefix != null) {
            factory.setTransactionIdPrefix(transactionIdPrefix);
        }
        return factory;
    }

}
