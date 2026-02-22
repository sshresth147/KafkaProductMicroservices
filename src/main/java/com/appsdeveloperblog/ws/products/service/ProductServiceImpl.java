package com.appsdeveloperblog.ws.products.service;

import com.appsdeveloperblog.ws.products.rest.CreateProductRestModel;
import org.slf4j.ILoggerFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.util.UUID;
import java.util.concurrent.CompletableFuture;

@Service

public class ProductServiceImpl  implements ProductService{

    KafkaTemplate <String, ProductCreatedEvent>kafkaTemplate;
    private final Logger LOGGER = LoggerFactory.getLogger(this.getClass());

    public ProductServiceImpl(KafkaTemplate<String, ProductCreatedEvent> kafkaTemplate)
    {
        this.kafkaTemplate = kafkaTemplate;
    }

    @Override
    public String createProduct(CreateProductRestModel productRestModel) {

        String productId = UUID.randomUUID().toString();
        //TODO : persist product details into database table before publishing the event

        ProductCreatedEvent productCreatedEvent = new ProductCreatedEvent(productId, productRestModel.getTitle(), productRestModel.getPrice(),
                productRestModel.getQuantity());



        CompletableFuture<SendResult<String, ProductCreatedEvent>> future =
                kafkaTemplate.send("product-created-events-topic", productId, productCreatedEvent);



        future.whenComplete((result, exception) -> {
            if(exception != null){
                LOGGER.error("*********** failed to send messages " + exception.getMessage());
            }else{
                LOGGER.info("*********** message sent succcessfully" + result.getRecordMetadata());
            }
        });

        future.join();//to make the call syncronously

        LOGGER.info("*********** Returning product ID");

        return productId;
    }
}
