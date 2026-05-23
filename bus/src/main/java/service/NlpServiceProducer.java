package service;

import services.ZipParser;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Produces;

@ApplicationScoped
public class NlpServiceProducer {

    @Produces
    @ApplicationScoped
    public ZipParser zipParser() {
        // nlp modülündeki saf Java sınıfını Quarkus bean'ine dönüştürür
        return new ZipParser(); 
    }

}