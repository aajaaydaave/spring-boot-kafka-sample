package com.example.springbootkafkasample;

import lombok.Data;

public class Message {
    private String topic;
    private String msg;
    
    public String getTopic() {
        return this.topic;
    }

    public void setTopic(String topic) {
        this.topic = topic;
    }
    
    public String getMsg() {
        return this.msg;
    }

    public void setMsg(String msg) {
        this.msg = msg;
    }
}
