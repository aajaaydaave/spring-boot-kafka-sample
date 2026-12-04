package com.example.springbootkafkasample;

import static com.example.springbootkafkasample.SpringBootKafkaSampleApplication.TOPIC_TEST_1;
import static com.example.springbootkafkasample.SpringBootKafkaSampleApplication.TOPIC_TEST_2;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;


@Component
public class Sender {

    private static Logger logger = LoggerFactory.getLogger(Sender.class);

    @Autowired
    private KafkaTemplate<String, Message> jsonKafkaTemplate;
    
    @Autowired
    private KafkaTemplate<String, String> template;

    void send(String topic, String msg) {
    	this.template.send(TOPIC_TEST_1, topic, msg);
        logger.info("Sent key="+topic
        		+", msg="+msg+" to topic:"+TOPIC_TEST_1);
    }
    
    void send(Message msg) {
        String key = String.valueOf(msg.getTopic());
        String msg2 = String.valueOf(msg.getMsg());
       
        this.jsonKafkaTemplate.send(TOPIC_TEST_2, key, msg);
        logger.info("Sent key="+key+", msg="+msg2+" to topic:"+TOPIC_TEST_2);
    }
}
