package com.example.springbootkafkasample;

import lombok.Data;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;

import com.example.springbootkafkasample.Message;

@RestController
public class MessageRestController {

    @Autowired
    private Sender sender;

    @PostMapping("/messages")
    public void sendMessage(@RequestBody Message message) {
        sender.send(message.getTopic(), message.getMsg());
    }
    
    @PostMapping("/messages/json")
    public void sendJsonMessage(@RequestBody Message message) {
        sender.send(message);
    }

}