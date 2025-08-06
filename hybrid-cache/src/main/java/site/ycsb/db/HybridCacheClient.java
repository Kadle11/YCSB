package site.ycsb.db.hybrid;

import site.ycsb.*;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;
import redis.clients.jedis.JedisPoolConfig;
import com.mongodb.client.*;
import org.bson.Document;

import java.util.Map;
import java.util.Set;
import java.util.Vector;
import java.util.HashMap;
// import java.util.concurrent.TimeUnit;

import com.fasterxml.jackson.databind.ObjectMapper;

/**
 * YCSB client binding for a hybrid Redis cache backed by MongoDB.
 */
public class HybridCacheClient extends DB {

  private JedisPool jedisPool;
  private MongoClient mongoClient;
  private MongoCollection<Document> collection;
  private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

  @Override
  public Status scan(String table, String startkey, int recordcount, Set<String> fields,
                    Vector<HashMap<String, ByteIterator>> result) {
    // Not implemented for hybrid cache; return NOT_IMPLEMENTED or ERROR
    return Status.NOT_IMPLEMENTED;
  }

  @Override
  public void init() throws DBException {
    try {
      // Connect to Redis
      String redisHost = getProperties().getProperty("redis.host", "127.0.0.1");
      int redisPort = Integer.parseInt(getProperties().getProperty("redis.port", "6379"));
      jedisPool = new JedisPool(new JedisPoolConfig(), redisHost, redisPort);

      // Connect to MongoDB
      mongoClient = MongoClients.create(getProperties().getProperty("mongodb.uri", "mongodb://localhost:27017"));
      String dbName = getProperties().getProperty("mongodb.database", "ycsb");
      String collectionName = getProperties().getProperty("mongodb.collection", "usertable");
      collection = mongoClient.getDatabase(dbName).getCollection(collectionName);

    } catch (Exception e) {
      throw new DBException(e);
    }
  }

  @Override
  public Status read(String table, String key, Set<String> fields, Map<String, ByteIterator> result) {
    try (Jedis jedis = jedisPool.getResource()) {
      // Try Redis cache
      String cachedJson = jedis.get(key);
      if (cachedJson != null) {
        Map<String, String> values = OBJECT_MAPPER.readValue(cachedJson, Map.class);

        if (fields == null || fields.isEmpty()) {
          // If no fields specified, return all cached fields
          for (Map.Entry<String, String> entry : values.entrySet()) {
            result.put(entry.getKey(), new StringByteIterator(entry.getValue()));
          }
        } else {        
          for (String field : fields) {
            String val = values.get(field);
            if (val != null) {
              result.put(field, new StringByteIterator(val));
            }
          }
        }
        return Status.OK;
      }

      // Cache miss: query MongoDB
      Document doc = collection.find(new Document("_id", key)).first();
      if (doc == null) {
        return Status.NOT_FOUND;
      }

      if (fields == null || fields.isEmpty()) {
        // If no fields specified, return all fields
        for (String field : doc.keySet()) {
          Object val = doc.get(field);
          if (val != null) {
            result.put(field, new StringByteIterator(val.toString()));
          }
        }
      } else {
        // Return only specified fields
        for (String field : fields) {
          Object val = doc.get(field);
          if (val != null) {
            result.put(field, new StringByteIterator(val.toString()));
          }
        }
      }

      // Cache result in Redis with TTL 60s
      jedis.setex(key, 60, doc.toJson());

      return Status.OK;

    } catch (Exception e) {
      e.printStackTrace();
      return Status.ERROR;
    }
  }

  @Override
  public Status insert(String table, String key, Map<String, ByteIterator> values) {
    try {
      Document doc = new Document("_id", key);
      for (Map.Entry<String, ByteIterator> entry : values.entrySet()) {
        doc.append(entry.getKey(), entry.getValue().toString());
      }
      collection.insertOne(doc);

      // Also set in Redis cache
      try (Jedis jedis = jedisPool.getResource()) {
        jedis.setex(key, 60, doc.toJson());
      }

      return Status.OK;
    } catch (Exception e) {
      e.printStackTrace();
      return Status.ERROR;
    }
  }

  @Override
  public Status update(String table, String key, Map<String, ByteIterator> values) {
    try {
      Document updates = new Document();
      for (Map.Entry<String, ByteIterator> entry : values.entrySet()) {
        updates.append(entry.getKey(), entry.getValue().toString());
      }
      collection.updateOne(new Document("_id", key), new Document("$set", updates));

      // Invalidate cache
      try (Jedis jedis = jedisPool.getResource()) {
        jedis.del(key);
      }

      return Status.OK;
    } catch (Exception e) {
      e.printStackTrace();
      return Status.ERROR;
    }
  }

  @Override
  public Status delete(String table, String key) {
    try {
      collection.deleteOne(new Document("_id", key));
      try (Jedis jedis = jedisPool.getResource()) {
        jedis.del(key);
      }
      return Status.OK;
    } catch (Exception e) {
      e.printStackTrace();
      return Status.ERROR;
    }
  }

  @Override
  public void cleanup() throws DBException {
    if (jedisPool != null) {
      jedisPool.close();
    }
    if (mongoClient != null) {
      mongoClient.close();
    }
  }
}
