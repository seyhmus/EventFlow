package service;

import io.quarkus.redis.datasource.RedisDataSource;
import io.quarkus.redis.datasource.hash.HashCommands;
import io.quarkus.redis.datasource.stream.StreamCommands;
import io.quarkus.redis.datasource.value.ValueCommands;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;

import java.io.IOException;
import java.util.Map;

import entities.Entity;

@ApplicationScoped
public class CacheService {

    private final ValueCommands<String, String> valueCommands;
    private final ValueCommands<String, String> entityCommands;
    private final HashCommands<String, String, String> hashCommands;
    private final StreamCommands<String, String, String> streamCommands;

    @Inject
    public CacheService(RedisDataSource redisDataSource) {
        this.valueCommands = redisDataSource.value(String.class);
        this.entityCommands = redisDataSource.value(String.class);
        this.hashCommands = redisDataSource.hash(String.class);
        this.streamCommands = redisDataSource.stream(String.class, String.class, String.class);
    }

    public void setString(String key, String value) {
        valueCommands.set(key, value);
    }

    public String getString(String key) {
        return valueCommands.get(key);
    }

    public void setHash(String key, String field, String value) {
        hashCommands.hset(key, field, value);
    }

    public String getHashField(String key, String field) {
        return hashCommands.hget(key, field);
    }

    public Map<String, String> getAllHashFields(String key) {
        return hashCommands.hgetall(key);
    }

    public void deleteWholeKey(String key) {
        valueCommands.getDataSource().key().del(key);
    }

    public void deleteHashField(String key, String field) {
        hashCommands.hdel(key, field);
    }

    public <T extends Entity> void setEntity(String key, T entity) {
        if (entity != null) {
            entityCommands.set(key, entity.toJSON());
        }
    }

    public <T extends Entity> T getEntity(String key, Class<T> clazz) {
        String jsonValue = entityCommands.get(key);
        if (jsonValue == null) {
            return null;
        }
        try {
            return Entity.fromJSON(jsonValue, clazz);
        } catch (IOException e) {
            throw new RuntimeException("Failed to deserialize Redis value to entity " + clazz.getSimpleName(), e);
        }
    }

    public StreamCommands<String, String, String> stream() {
        return this.streamCommands;
    }
}