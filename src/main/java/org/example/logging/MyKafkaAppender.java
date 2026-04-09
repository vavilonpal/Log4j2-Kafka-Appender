package org.example.logging;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.logging.log4j.core.*;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.plugins.Plugin;
import org.apache.logging.log4j.core.config.plugins.PluginAttribute;
import org.apache.logging.log4j.core.config.plugins.PluginElement;
import org.apache.logging.log4j.core.config.plugins.PluginFactory;

import java.io.Serializable;
import java.util.Properties;

@Plugin(
        name = "org.example.logging.MyKafkaAppender",
        category = Core.CATEGORY_NAME,
        elementType = Appender.ELEMENT_TYPE,
        printObject = true
)
public class MyKafkaAppender extends AbstractAppender {
        private final KafkaProducer<String, String> producer;
        private final String topic;

        protected MyKafkaAppender(String name, Filter filter, Layout<? extends Serializable> layout, String bootstrapServers, String topic) {
            super(name, filter, layout, true, null);
            this.topic = topic;

            Properties props = new Properties();
            props.put("bootstrap.servers", bootstrapServers);
            props.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
            props.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");
            this.producer = new KafkaProducer<>(props);
        }

        @Override
        public void append(LogEvent event) {
            String message = new String(getLayout().toByteArray(event));
            producer.send(new ProducerRecord<>(topic, message));
        }

        @PluginFactory
        public static MyKafkaAppender createAppender(
                @PluginAttribute("name") String name,
                @PluginAttribute("topic") String topic,
                @PluginAttribute("bootstrapServers") String bootstrapServers,
                @PluginElement("Layout") Layout<? extends Serializable> layout,
                @PluginElement("Filter") Filter filter) {

            return new MyKafkaAppender(name, filter, layout, bootstrapServers, topic);
        }

        @Override
        public void stop() {
            super.stop();
            producer.close();
        }
    }
