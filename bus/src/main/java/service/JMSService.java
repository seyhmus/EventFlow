package service;

import java.util.HashMap;
import java.util.Map;

import jakarta.annotation.PostConstruct;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import jakarta.jms.ConnectionFactory;
import jakarta.jms.JMSConsumer;
import jakarta.jms.JMSContext;
import jakarta.jms.JMSException;
import jakarta.jms.JMSProducer;
import jakarta.jms.JMSRuntimeException;
import jakarta.jms.Queue;

import entities.Entity;

@ApplicationScoped
public class JMSService {

    @Inject
    ConnectionFactory connectionFactory;

    JMSContext context;

    final Map<String, Queue> queues = new HashMap<>();
    final Map<String, JMSProducer> producers = new HashMap<>();
    final Map<String, JMSConsumer> consumers = new HashMap<>();
    
    @PostConstruct
    void init() {
        context = connectionFactory.createContext(JMSContext.AUTO_ACKNOWLEDGE);
    }

    public Queue getQueue(String name) throws JMSException {
        if(!queues.containsKey(name))
            queues.put(name, context.createQueue(name));
        return queues.get(name);
    }

    public JMSConsumer getConsumer(String name) throws JMSRuntimeException {
        if(!consumers.containsKey(name))
            consumers.put(name, context.createConsumer(queues.get(name)));
        return consumers.get(name);
    }

    public JMSProducer getProducer(String name) throws JMSException {
        if(!producers.containsKey(name))
            producers.put(name, context.createProducer());
        return producers.get(name);
    }
    
    public <T extends Entity> void publish(T entity) throws JMSException {
        String name = entity.className();
        getProducer(name).send(getQueue(name), context.createTextMessage(entity.toJSON()));
    }

    public <T extends Entity> T receive(Class<T> C) {
        String name = C.getSimpleName();
        return getConsumer(name).receiveBody(C);
    }

    public void close() {
        context.close();
    }
    
}
