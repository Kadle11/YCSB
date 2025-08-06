package site.ycsb.db.hybrid;

import site.ycsb.*;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisCommands;
import com.mongodb.client.*;
import org.bson.Document;

import java.util.Map;
import java.util.Set;
import java.util.Vector;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.io.Closeable;
import java.io.IOException;

// import java.util.concurrent.TimeUnit;

import com.fasterxml.jackson.databind.ObjectMapper;

/**
 * YCSB client binding for a hybrid Redis cache backed by MongoDB.
 */
public class HybridCacheClient extends DB {

  private JedisCommands jedis;
  private MongoClient mongoClient;
  private MongoCollection<Document> collection;
  private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();
  public static final String INDEX_KEY = "_indices";


  /*
   * Calculate a hash for a key to store it in an index. The actual return value
   * of this function is not interesting -- it primarily needs to be fast and
   * scattered along the whole space of doubles. In a real world scenario one
   * would probably use the ASCII values of the keys.
   */
  private double hash(String key) {
    return key.hashCode();
  }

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
      jedis = new Jedis(redisHost, redisPort);

      ((Jedis) jedis).connect();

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
    
    // Check Redis cache first
    if (fields == null) {
      StringByteIterator.putAllAsByteIterators(result, jedis.hgetAll(key));
    } else {
      String[] fieldArray =
          (String[]) fields.toArray(new String[fields.size()]);
      List<String> values = jedis.hmget(key, fieldArray);

      Iterator<String> fieldIterator = fields.iterator();
      Iterator<String> valueIterator = values.iterator();

      while (fieldIterator.hasNext() && valueIterator.hasNext()) {
        result.put(fieldIterator.next(),
            new StringByteIterator(valueIterator.next()));
      }
      assert !fieldIterator.hasNext() && !valueIterator.hasNext();
    }

    if (!result.isEmpty()) {
      return Status.OK;
    }
   
    // Cache miss: query MongoDB
    Document doc = collection.find(new Document("_id", key)).first();
    if (doc == null) {
      return Status.NOT_FOUND;
    }
    
    Map<String, ByteIterator> mongoResult = new HashMap<>();
    if (fields == null) {
      // If no fields specified, return all fields
      for (String field : doc.keySet()) {
        Object val = doc.get(field);
        if (val != null) {
          StringByteIterator v2s = new StringByteIterator(val.toString());
          mongoResult.put(field, v2s);
          result.put(field, v2s);
        }
      }
    } else {
      // Return only specified fields
      for (String field : fields) {
        Object val = doc.get(field);
        if (val != null) {
          StringByteIterator v2s = new StringByteIterator(val.toString());
          mongoResult.put(field, v2s);
          result.put(field, v2s);
        }
      }
    }

    // Store in Redis cache
    if(jedis.hmset(key, StringByteIterator.getStringMap(mongoResult)).equals("OK")) {
      jedis.zadd(INDEX_KEY, hash(key), key);
    } else {
      return Status.ERROR;
    }

    return Status.OK;   
  }

  @Override
  public Status insert(String table, String key, Map<String, ByteIterator> values) {
    try {
      Document doc = new Document("_id", key);

      for (Map.Entry<String, ByteIterator> entry : values.entrySet()) {
        doc.put(entry.getKey(), entry.getValue().toString());
      }

      collection.insertOne(doc);

      // Store in Redis cache
      if (jedis.hmset(key, StringByteIterator.getStringMap(values)).equals("OK")) {
        jedis.zadd(INDEX_KEY, hash(key), key);
      } else {
        return Status.ERROR;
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
        updates.put(entry.getKey(), entry.getValue().toString());
      }

      collection.updateOne(new Document("_id", key), new Document("$set", updates));

      // Update in Redis cache
      if (!jedis.hmset(key, StringByteIterator.getStringMap(values)).equals("OK")) {
        return Status.ERROR;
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

      // Remove from Redis cache
      if (jedis.del(key) == 0 && jedis.zrem(INDEX_KEY, key) == 0) {
        return Status.ERROR;
      }

      return Status.OK;
    } catch (Exception e) {
      e.printStackTrace();
      return Status.ERROR;
    }
  }

  @Override
  public void cleanup() throws DBException {
    try {
      ((Closeable) jedis).close();
    } catch (IOException e) {
      throw new DBException("Closing connection failed.");
    }
    
    if (mongoClient != null) {
      mongoClient.close();
    }
  }
}
