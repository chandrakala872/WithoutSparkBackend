//package com.demo.controller;
//
//import org.springframework.beans.factory.annotation.Autowired;
//import org.springframework.messaging.simp.SimpMessagingTemplate;
//import org.springframework.stereotype.Controller;
//
//import com.demo.dto.MigrationProgress;
//
//import org.slf4j.Logger;
//import org.slf4j.LoggerFactory;
//@Controller
//public class MigrationProgressController {
//	  private static final Logger logger = LoggerFactory.getLogger(MigrationProgressController.class);
//    @Autowired
//    private SimpMessagingTemplate messagingTemplate;
//
//    public void sendProgressUpdate(String database, String collection, 
//                                  int transferred, int total, String status) {
//        try {
//    	MigrationProgress progress = new MigrationProgress(
//            database, 
//            collection, 
//            transferred, 
//            total, 
//            status
//        );
//        
//        messagingTemplate.convertAndSend(
//            "/topic/migration-progress", 
//            progress
//        );
//        }catch (Exception e) {
//            logger.error("Failed to send progress update", e);
//        }
//    }
//    }



//this is real code

//package com.demo.controller;
//
//import org.springframework.beans.factory.annotation.Autowired;
//import org.springframework.messaging.simp.SimpMessagingTemplate;
//import org.springframework.stereotype.Controller;
//
//import com.demo.dto.MigrationProgress;
//
//import org.slf4j.Logger;
//import org.slf4j.LoggerFactory;
//
//@Controller
//public class MigrationProgressController {
//    private static final Logger logger = LoggerFactory.getLogger(MigrationProgressController.class);
//
//    @Autowired
//    private SimpMessagingTemplate messagingTemplate;
//
//    public void sendProgressUpdate(String database, String collection, 
//                                  int transferred, int total, String status) {
//        try {
//            MigrationProgress progress = new MigrationProgress(
//                database, 
//                collection, 
//                transferred, 
//                total, 
//                status
//            );
//        
//            messagingTemplate.convertAndSend(
//                "/topic/migration-progress", 
//                progress
//            );
//        } catch (Exception e) {
//            logger.error("Failed to send progress update", e);
//        }
//    }
//}
//
//



//package com.demo.controller;
//
//import org.springframework.beans.factory.annotation.Autowired;
//import org.springframework.messaging.simp.SimpMessagingTemplate;
//import org.springframework.stereotype.Controller;
//
//import com.demo.dto.MigrationProgress;
//
//import org.slf4j.Logger;
//import org.slf4j.LoggerFactory;
//import java.util.HashMap;
//import java.util.Map;
//
//@Controller
//public class MigrationProgressController {
//    private static final Logger logger = LoggerFactory.getLogger(MigrationProgressController.class);
//
//    @Autowired
//    private SimpMessagingTemplate messagingTemplate;
//
//    public void sendProgressUpdate(String database, String collection, 
//                                  int transferred, int total, String status) {
//        sendProgressUpdate(database, collection, transferred, total, status, "MIGRATION", 0, null);
//    }
//
//    // Enhanced method for CDC operations
//    public void sendProgressUpdate(String database, String collection, 
//                                  int transferred, int total, String status,
//                                  String operationType, int changeCount, 
//                                  Map<String, Object> details) {
//        try {
//            MigrationProgress progress = new MigrationProgress(
//                database, collection, transferred, total, status, 
//                operationType, changeCount, details
//            );
//        
//            messagingTemplate.convertAndSend("/topic/migration-progress", progress);
//            logger.info("Progress update sent: {}.{} - {} - {} changes", 
//                       database, collection, operationType, changeCount);
//        } catch (Exception e) {
//            logger.error("Failed to send progress update", e);
//        }
//    }
//
//    // Specific methods for CDC events
//    public void sendInsertEvent(String database, String collection, 
//                               int currentCount, int newTotal, int insertedCount) {
//        Map<String, Object> details = new HashMap<>();
//        details.put("message", insertedCount + " document(s) inserted during migration");
//        details.put("eventType", "INSERT");
//        
//        sendProgressUpdate(database, collection, currentCount, newTotal, 
//                          "CDC_UPDATE", "INSERT", insertedCount, details);
//    }
//
//    public void sendDeleteEvent(String database, String collection, 
//                               int currentCount, int newTotal, int deletedCount) {
//        Map<String, Object> details = new HashMap<>();
//        details.put("message", deletedCount + " document(s) deleted during migration");
//        details.put("eventType", "DELETE");
//        
//        sendProgressUpdate(database, collection, currentCount, newTotal, 
//                          "CDC_UPDATE", "DELETE", deletedCount, details);
//    }
//
//    public void sendDropEvent(String database, String collection, 
//                             String droppedCollection, int deletedCount) {
//        Map<String, Object> details = new HashMap<>();
//        details.put("droppedCollection", droppedCollection);
//        details.put("message", "Collection '" + droppedCollection + "' dropped. " + 
//                             deletedCount + " documents deleted from Couchbase");
//        details.put("eventType", "DROP");
//        
//        sendProgressUpdate(database, collection, 0, 0, 
//                          "CDC_UPDATE", "DROP", deletedCount, details);
//    }
//    
//    public void sendInitialCount(String database, String collection, int totalDocs) {
//        Map<String, Object> details = new HashMap<>();
//        details.put("message", "Initial document count: " + totalDocs);
//        details.put("eventType", "INITIAL_COUNT");
//        
//        sendProgressUpdate(database, collection, 0, totalDocs, 
//                          "STARTED", "MIGRATION", 0, details);
//    }
//}





//this code is working for CDCprogress bar
//package com.demo.controller;
//
//import org.springframework.beans.factory.annotation.Autowired;
//import org.springframework.messaging.simp.SimpMessagingTemplate;
//import org.springframework.stereotype.Controller;
//
//import com.demo.dto.MigrationProgress;
//
//import org.slf4j.Logger;
//import org.slf4j.LoggerFactory;
//import java.util.HashMap;
//import java.util.Map;
//import java.util.concurrent.ConcurrentHashMap;
//
//@Controller
//public class MigrationProgressController {
//    private static final Logger logger = LoggerFactory.getLogger(MigrationProgressController.class);
//
//    @Autowired
//    private SimpMessagingTemplate messagingTemplate;
//
//    // Track current totals for each migration
//    private final ConcurrentHashMap<String, Integer> currentTotals = new ConcurrentHashMap<>();
//    private final ConcurrentHashMap<String, Integer> initialTotals = new ConcurrentHashMap<>();
//
//    public void sendProgressUpdate(String database, String collection, 
//                                  int transferred, int total, String status) {
//        String migrationKey = database + "." + collection;
//        int currentTotal = currentTotals.getOrDefault(migrationKey, total);
//        sendProgressUpdate(database, collection, transferred, total, currentTotal, status, 
//                          "MIGRATION", 0, null);
//    }
//
//    // Enhanced method with currentTotal
//    public void sendProgressUpdate(String database, String collection, 
//                                  int transferred, int total, int currentTotal,
//                                  String status, String operationType, int changeCount, 
//                                  Map<String, Object> details) {
//        try {
//            MigrationProgress progress = new MigrationProgress(
//                database, collection, transferred, total, currentTotal, status, 
//                operationType, changeCount, details
//            );
//        
//            messagingTemplate.convertAndSend("/topic/migration-progress", progress);
//            logger.info("Progress update sent: {}.{} - {}/{} ({} changes)", 
//                       database, collection, transferred, currentTotal, changeCount);
//        } catch (Exception e) {
//            logger.error("Failed to send progress update", e);
//        }
//    }
//
//    public void sendInsertEvent(String database, String collection, 
//                               int currentCount, int newTotal, int insertedCount) {
//        String migrationKey = database + "." + collection;
//        currentTotals.put(migrationKey, newTotal);
//        
//        Map<String, Object> details = new HashMap<>();
//        details.put("message", insertedCount + " document(s) inserted during migration");
//        details.put("eventType", "INSERT");
//        
//        int initialTotal = initialTotals.getOrDefault(migrationKey, newTotal - insertedCount);
//        
//        sendProgressUpdate(database, collection, currentCount, initialTotal, newTotal, 
//                          "CDC_UPDATE", "INSERT", insertedCount, details);
//    }
//
//    public void sendDeleteEvent(String database, String collection, 
//                               int currentCount, int newTotal, int deletedCount) {
//        String migrationKey = database + "." + collection;
//        currentTotals.put(migrationKey, newTotal);
//        
//        Map<String, Object> details = new HashMap<>();
//        details.put("message", deletedCount + " document(s) deleted during migration");
//        details.put("eventType", "DELETE");
//        
//        int initialTotal = initialTotals.getOrDefault(migrationKey, newTotal + deletedCount);
//        
//        sendProgressUpdate(database, collection, currentCount, initialTotal, newTotal, 
//                          "CDC_UPDATE", "DELETE", deletedCount, details);
//    }
//
//    public void sendDropEvent(String database, String collection, 
//                             String droppedCollection, int deletedCount) {
//        Map<String, Object> details = new HashMap<>();
//        details.put("droppedCollection", droppedCollection);
//        details.put("message", "Collection '" + droppedCollection + "' dropped. " + 
//                             deletedCount + " documents deleted from Couchbase");
//        details.put("eventType", "DROP");
//        
//        sendProgressUpdate(database, collection, 0, 0, 0, 
//                          "CDC_UPDATE", "DROP", deletedCount, details);
//    }
//    
//    public void sendInitialCount(String database, String collection, int totalDocs) {
//        String migrationKey = database + "." + collection;
//        initialTotals.put(migrationKey, totalDocs);
//        currentTotals.put(migrationKey, totalDocs);
//        
//        Map<String, Object> details = new HashMap<>();
//        details.put("message", "Initial document count: " + totalDocs);
//        details.put("eventType", "INITIAL_COUNT");
//        
//        sendProgressUpdate(database, collection, 0, totalDocs, totalDocs, 
//                          "STARTED", "MIGRATION", 0, details);
//    }
//    
//    public void updateCurrentTotal(String database, String collection, int newTotal) {
//        String migrationKey = database + "." + collection;
//        currentTotals.put(migrationKey, newTotal);
//    }
//    
//    public int getCurrentTotal(String database, String collection) {
//        String migrationKey = database + "." + collection;
//        return currentTotals.getOrDefault(migrationKey, 0);
//    }
//}




//time


//package com.demo.controller;
//
//import org.springframework.beans.factory.annotation.Autowired;
//import org.springframework.messaging.simp.SimpMessagingTemplate;
//import org.springframework.stereotype.Controller;
//
//import com.demo.dto.MigrationProgress;
//import com.demo.dto.CompetionData;
//
//import org.slf4j.Logger;
//import org.slf4j.LoggerFactory;
//import java.util.HashMap;
//import java.util.Map;
//import java.util.concurrent.ConcurrentHashMap;
//
//@Controller
//public class MigrationProgressController {
//    private static final Logger logger = LoggerFactory.getLogger(MigrationProgressController.class);
//
//    @Autowired
//    private SimpMessagingTemplate messagingTemplate;
//
//    // Track current totals for each migration
//    private final ConcurrentHashMap<String, Integer> currentTotals = new ConcurrentHashMap<>();
//    private final ConcurrentHashMap<String, Integer> initialTotals = new ConcurrentHashMap<>();
//    // Track start times for each migration
//    private final ConcurrentHashMap<String, Long> startTimes = new ConcurrentHashMap<>();
//
//    // New method to handle CompletionData
//    public void sendDetailedProgressUpdate(CompetionData completionData) {
//        try {
//            MigrationProgress progress = new MigrationProgress(
//                completionData.getDatabase(),
//                completionData.getCollection(),
//                completionData.getTransferred(),
//                completionData.getTotal(),
//                completionData.getCurrentTotal(),
//                completionData.getStatus(),
//                completionData.getOperationType(),
//                completionData.getChangeCount(),
//                completionData.getDetails(),
//                completionData.getDurationMs(),
//                completionData.getSpeed()
//            );
//            
//            messagingTemplate.convertAndSend("/topic/migration-progress", progress);
//            
//            logger.info("Detailed progress update sent: {}.{} - {}/{} ({} changes, Status: {}, Duration: {}ms, Speed: {}/s)", 
//                       completionData.getDatabase(), 
//                       completionData.getCollection(),
//                       completionData.getTransferred(),
//                       completionData.getCurrentTotal(),
//                       completionData.getChangeCount(),
//                       completionData.getStatus(),
//                       completionData.getDurationMs(),
//                       completionData.getSpeed());
//            
//        } catch (Exception e) {
//            logger.error("Failed to send detailed progress update", e);
//        }
//    }
//
//    // Overloaded method for Map input (from DataTransferService)
//    public void sendDetailedProgressUpdate(Map<String, Object> completionData) {
//        try {
//            CompetionData data = new CompetionData();
//            data.setDatabase((String) completionData.get("database"));
//            data.setCollection((String) completionData.get("collection"));
//            data.setTransferred((Integer) completionData.getOrDefault("transferred", 0));
//            data.setTotal((Integer) completionData.getOrDefault("total", 0));
//            data.setCurrentTotal((Integer) completionData.getOrDefault("currentTotal", 0));
//            data.setStatus((String) completionData.getOrDefault("status", "UNKNOWN"));
//            data.setOperationType((String) completionData.getOrDefault("operationType", "MIGRATION"));
//            data.setChangeCount((Integer) completionData.getOrDefault("changeCount", 0));
//            data.setDetails((Map<String, Object>) completionData.getOrDefault("details", new HashMap<>()));
//            data.setDurationMs(((Number) completionData.getOrDefault("durationMs", 0L)).longValue());
//            data.setSpeed(((Number) completionData.getOrDefault("speed", 0L)).longValue());
//            
//            sendDetailedProgressUpdate(data);
//        } catch (Exception e) {
//            logger.error("Failed to convert map to CompletionData", e);
//        }
//    }
//
//    // Existing methods with duration/speed support
//    public void sendProgressUpdate(String database, String collection, 
//                                  int transferred, int total, String status) {
//        String migrationKey = database + "." + collection;
//        int currentTotal = currentTotals.getOrDefault(migrationKey, total);
//        sendProgressUpdate(database, collection, transferred, total, currentTotal, status, 
//                          "MIGRATION", 0, null, null, null);
//    }
//
//    public void sendProgressUpdate(String database, String collection, 
//                                  int transferred, int total, int currentTotal,
//                                  String status, String operationType, int changeCount, 
//                                  Map<String, Object> details, Long durationMs, Long speed) {
//        try {
//            MigrationProgress progress = new MigrationProgress(
//                database, collection, transferred, total, currentTotal, status, 
//                operationType, changeCount, details, durationMs, speed
//            );
//        
//            messagingTemplate.convertAndSend("/topic/migration-progress", progress);
//            
//            String logMsg = String.format("Progress update sent: %s.%s - %d/%d (%d changes)", 
//                       database, collection, transferred, currentTotal, changeCount);
//            
//            if (durationMs != null && speed != null) {
//                logMsg += String.format(", Duration: %dms, Speed: %d/s", durationMs, speed);
//            }
//            
//            logger.info(logMsg);
//        } catch (Exception e) {
//            logger.error("Failed to send progress update", e);
//        }
//    }
//
//    // Track migration start time
//    public void startMigrationTracking(String database, String collection) {
//        String migrationKey = database + "." + collection;
//        startTimes.put(migrationKey, System.currentTimeMillis());
//        logger.info("Started tracking migration time for {}.{}", database, collection);
//    }
//
//    // Get elapsed time for a migration
//    public long getElapsedTime(String database, String collection) {
//        String migrationKey = database + "." + collection;
//        Long startTime = startTimes.get(migrationKey);
//        if (startTime != null) {
//            return System.currentTimeMillis() - startTime;
//        }
//        return 0L;
//    }
//
//    // Remove migration tracking
//    public void stopMigrationTracking(String database, String collection) {
//        String migrationKey = database + "." + collection;
//        startTimes.remove(migrationKey);
//        logger.info("Stopped tracking migration time for {}.{}", database, collection);
//    }
//
//    // Calculate current speed
//    public long calculateCurrentSpeed(String database, String collection, int transferred) {
//        long elapsedTime = getElapsedTime(database, collection);
//        if (elapsedTime > 0) {
//            return (transferred * 1000L) / elapsedTime;
//        }
//        return 0L;
//    }
//
//    // Existing methods remain unchanged but call updated sendProgressUpdate
//    public void sendInsertEvent(String database, String collection, 
//                               int currentCount, int newTotal, int insertedCount) {
//        String migrationKey = database + "." + collection;
//        currentTotals.put(migrationKey, newTotal);
//        
//        Map<String, Object> details = new HashMap<>();
//        details.put("message", insertedCount + " document(s) inserted during migration");
//        details.put("eventType", "INSERT");
//        
//        int initialTotal = initialTotals.getOrDefault(migrationKey, newTotal - insertedCount);
//        
//        // Calculate current duration and speed
//        long durationMs = getElapsedTime(database, collection);
//        long speed = calculateCurrentSpeed(database, collection, currentCount);
//        
//        sendProgressUpdate(database, collection, currentCount, initialTotal, newTotal, 
//                          "CDC_UPDATE", "INSERT", insertedCount, details, durationMs, speed);
//    }
//
//    public void sendDeleteEvent(String database, String collection, 
//                               int currentCount, int newTotal, int deletedCount) {
//        String migrationKey = database + "." + collection;
//        currentTotals.put(migrationKey, newTotal);
//        
//        Map<String, Object> details = new HashMap<>();
//        details.put("message", deletedCount + " document(s) deleted during migration");
//        details.put("eventType", "DELETE");
//        
//        int initialTotal = initialTotals.getOrDefault(migrationKey, newTotal + deletedCount);
//        
//        // Calculate current duration and speed
//        long durationMs = getElapsedTime(database, collection);
//        long speed = calculateCurrentSpeed(database, collection, currentCount);
//        
//        sendProgressUpdate(database, collection, currentCount, initialTotal, newTotal, 
//                          "CDC_UPDATE", "DELETE", deletedCount, details, durationMs, speed);
//    }
//
//    public void sendDropEvent(String database, String collection, 
//                             String droppedCollection, int deletedCount) {
//        Map<String, Object> details = new HashMap<>();
//        details.put("droppedCollection", droppedCollection);
//        details.put("message", "Collection '" + droppedCollection + "' dropped. " + 
//                             deletedCount + " documents deleted from Couchbase");
//        details.put("eventType", "DROP");
//        
//        sendProgressUpdate(database, collection, 0, 0, 0, 
//                          "CDC_UPDATE", "DROP", deletedCount, details, null, null);
//    }
//    
//    public void sendInitialCount(String database, String collection, int totalDocs) {
//        String migrationKey = database + "." + collection;
//        initialTotals.put(migrationKey, totalDocs);
//        currentTotals.put(migrationKey, totalDocs);
//        
//        Map<String, Object> details = new HashMap<>();
//        details.put("message", "Initial document count: " + totalDocs);
//        details.put("eventType", "INITIAL_COUNT");
//        
//        // Start tracking time for this migration
//        startMigrationTracking(database, collection);
//        
//        sendProgressUpdate(database, collection, 0, totalDocs, totalDocs, 
//                          "STARTED", "MIGRATION", 0, details, 0L, 0L);
//    }
//    
//    public void updateCurrentTotal(String database, String collection, int newTotal) {
//        String migrationKey = database + "." + collection;
//        currentTotals.put(migrationKey, newTotal);
//    }
//    
//    public int getCurrentTotal(String database, String collection) {
//        String migrationKey = database + "." + collection;
//        return currentTotals.getOrDefault(migrationKey, 0);
//    }
//}

//time with sec


//package com.demo.controller;
//
//import org.springframework.beans.factory.annotation.Autowired;
//import org.springframework.messaging.simp.SimpMessagingTemplate;
//import org.springframework.stereotype.Controller;
//
//import com.demo.dto.MigrationProgress;
//import com.demo.dto.CompetionData;
//
//import org.slf4j.Logger;
//import org.slf4j.LoggerFactory;
//import java.util.HashMap;
//import java.util.Map;
//import java.util.concurrent.ConcurrentHashMap;
//
//@Controller
//public class MigrationProgressController {
//    private static final Logger logger = LoggerFactory.getLogger(MigrationProgressController.class);
//
//    @Autowired
//    private SimpMessagingTemplate messagingTemplate;
//
//    // Track current totals for each migration
//    private final ConcurrentHashMap<String, Integer> currentTotals = new ConcurrentHashMap<>();
//    private final ConcurrentHashMap<String, Integer> initialTotals = new ConcurrentHashMap<>();
//    // Track start times for each migration
//    private final ConcurrentHashMap<String, Long> startTimes = new ConcurrentHashMap<>();
//
//    // New method to handle CompletionData
//    public void sendDetailedProgressUpdate(CompetionData completionData) {
//        try {
//            MigrationProgress progress = new MigrationProgress(
//                completionData.getDatabase(),
//                completionData.getCollection(),
//                completionData.getTransferred(),
//                completionData.getTotal(),
//                completionData.getCurrentTotal(),
//                completionData.getStatus(),
//                completionData.getOperationType(),
//                completionData.getChangeCount(),
//                completionData.getDetails(),
//                completionData.getDurationMs(),
//                completionData.getSpeed()
//            );
//            
//            messagingTemplate.convertAndSend("/topic/migration-progress", progress);
//            
//            logger.info("Detailed progress update sent: {}.{} - {}/{} ({} changes, Status: {}, Duration: {}ms, Speed: {}/s)", 
//                       completionData.getDatabase(), 
//                       completionData.getCollection(),
//                       completionData.getTransferred(),
//                       completionData.getCurrentTotal(),
//                       completionData.getChangeCount(),
//                       completionData.getStatus(),
//                       completionData.getDurationMs(),
//                       completionData.getSpeed());
//            
//        } catch (Exception e) {
//            logger.error("Failed to send detailed progress update", e);
//        }
//    }
//
//    // Overloaded method for Map input (from DataTransferService)
//    public void sendDetailedProgressUpdate(Map<String, Object> completionData) {
//        try {
//            CompetionData data = new CompetionData();
//            data.setDatabase((String) completionData.get("database"));
//            data.setCollection((String) completionData.get("collection"));
//            data.setTransferred((Integer) completionData.getOrDefault("transferred", 0));
//            data.setTotal((Integer) completionData.getOrDefault("total", 0));
//            data.setCurrentTotal((Integer) completionData.getOrDefault("currentTotal", 0));
//            data.setStatus((String) completionData.getOrDefault("status", "UNKNOWN"));
//            data.setOperationType((String) completionData.getOrDefault("operationType", "MIGRATION"));
//            data.setChangeCount((Integer) completionData.getOrDefault("changeCount", 0));
//            data.setDetails((Map<String, Object>) completionData.getOrDefault("details", new HashMap<>()));
//            data.setDurationMs(((Number) completionData.getOrDefault("durationMs", 0L)).longValue());
//            data.setSpeed(((Number) completionData.getOrDefault("speed", 0L)).longValue());
//            
//            sendDetailedProgressUpdate(data);
//        } catch (Exception e) {
//            logger.error("Failed to convert map to CompletionData", e);
//        }
//    }
//
//    // Existing methods with duration/speed support
//    public void sendProgressUpdate(String database, String collection, 
//                                  int transferred, int total, String status) {
//        String migrationKey = database + "." + collection;
//        int currentTotal = currentTotals.getOrDefault(migrationKey, total);
//        sendProgressUpdate(database, collection, transferred, total, currentTotal, status, 
//                          "MIGRATION", 0, null, null, null);
//    }
//
//    public void sendProgressUpdate(String database, String collection, 
//                                  int transferred, int total, int currentTotal,
//                                  String status, String operationType, int changeCount, 
//                                  Map<String, Object> details, Long durationMs, Long speed) {
//        try {
//            MigrationProgress progress = new MigrationProgress(
//                database, collection, transferred, total, currentTotal, status, 
//                operationType, changeCount, details, durationMs, speed
//            );
//        
//            messagingTemplate.convertAndSend("/topic/migration-progress", progress);
//            
//            String logMsg = String.format("Progress update sent: %s.%s - %d/%d (%d changes)", 
//                       database, collection, transferred, currentTotal, changeCount);
//            
//            if (durationMs != null && speed != null) {
//                logMsg += String.format(", Duration: %dms, Speed: %d/s", durationMs, speed);
//            }
//            
//            logger.info(logMsg);
//        } catch (Exception e) {
//            logger.error("Failed to send progress update", e);
//        }
//    }
//
//    // Track migration start time
//    public void startMigrationTracking(String database, String collection) {
//        String migrationKey = database + "." + collection;
//        startTimes.put(migrationKey, System.currentTimeMillis());
//        logger.info("Started tracking migration time for {}.{}", database, collection);
//    }
//
//    // Get elapsed time for a migration
//    public long getElapsedTime(String database, String collection) {
//        String migrationKey = database + "." + collection;
//        Long startTime = startTimes.get(migrationKey);
//        if (startTime != null) {
//            return System.currentTimeMillis() - startTime;
//        }
//        return 0L;
//    }
//
//    // Remove migration tracking
//    public void stopMigrationTracking(String database, String collection) {
//        String migrationKey = database + "." + collection;
//        startTimes.remove(migrationKey);
//        logger.info("Stopped tracking migration time for {}.{}", database, collection);
//    }
//
//    // Calculate current speed
//    public long calculateCurrentSpeed(String database, String collection, int transferred) {
//        long elapsedTime = getElapsedTime(database, collection);
//        if (elapsedTime > 0) {
//            return (transferred * 1000L) / elapsedTime;
//        }
//        return 0L;
//    }
//
//    // Existing methods remain unchanged but call updated sendProgressUpdate
//    public void sendInsertEvent(String database, String collection, 
//                               int currentCount, int newTotal, int insertedCount) {
//        String migrationKey = database + "." + collection;
//        currentTotals.put(migrationKey, newTotal);
//        
//        Map<String, Object> details = new HashMap<>();
//        details.put("message", insertedCount + " document(s) inserted during migration");
//        details.put("eventType", "INSERT");
//        
//        int initialTotal = initialTotals.getOrDefault(migrationKey, newTotal - insertedCount);
//        
//        // Calculate current duration and speed
//        long durationMs = getElapsedTime(database, collection);
//        long speed = calculateCurrentSpeed(database, collection, currentCount);
//        
//        sendProgressUpdate(database, collection, currentCount, initialTotal, newTotal, 
//                          "CDC_UPDATE", "INSERT", insertedCount, details, durationMs, speed);
//    }
//
//    public void sendDeleteEvent(String database, String collection, 
//                               int currentCount, int newTotal, int deletedCount) {
//        String migrationKey = database + "." + collection;
//        currentTotals.put(migrationKey, newTotal);
//        
//        Map<String, Object> details = new HashMap<>();
//        details.put("message", deletedCount + " document(s) deleted during migration");
//        details.put("eventType", "DELETE");
//        
//        int initialTotal = initialTotals.getOrDefault(migrationKey, newTotal + deletedCount);
//        
//        // Calculate current duration and speed
//        long durationMs = getElapsedTime(database, collection);
//        long speed = calculateCurrentSpeed(database, collection, currentCount);
//        
//        sendProgressUpdate(database, collection, currentCount, initialTotal, newTotal, 
//                          "CDC_UPDATE", "DELETE", deletedCount, details, durationMs, speed);
//    }
//
//    public void sendDropEvent(String database, String collection, 
//                             String droppedCollection, int deletedCount) {
//        Map<String, Object> details = new HashMap<>();
//        details.put("droppedCollection", droppedCollection);
//        details.put("message", "Collection '" + droppedCollection + "' dropped. " + 
//                             deletedCount + " documents deleted from Couchbase");
//        details.put("eventType", "DROP");
//        
//        sendProgressUpdate(database, collection, 0, 0, 0, 
//                          "CDC_UPDATE", "DROP", deletedCount, details, null, null);
//    }
//    
//    public void sendInitialCount(String database, String collection, int totalDocs) {
//        String migrationKey = database + "." + collection;
//        initialTotals.put(migrationKey, totalDocs);
//        currentTotals.put(migrationKey, totalDocs);
//        
//        Map<String, Object> details = new HashMap<>();
//        details.put("message", "Initial document count: " + totalDocs);
//        details.put("eventType", "INITIAL_COUNT");
//        
//        // Start tracking time for this migration
//        startMigrationTracking(database, collection);
//        
//        sendProgressUpdate(database, collection, 0, totalDocs, totalDocs, 
//                          "STARTED", "MIGRATION", 0, details, 0L, 0L);
//    }
//    
//    public void updateCurrentTotal(String database, String collection, int newTotal) {
//        String migrationKey = database + "." + collection;
//        currentTotals.put(migrationKey, newTotal);
//    }
//    
//    public int getCurrentTotal(String database, String collection) {
//        String migrationKey = database + "." + collection;
//        return currentTotals.getOrDefault(migrationKey, 0);
//    }
//}
//


//with milli seconds it is correct code 

//package com.demo.controller;
//
//import java.util.HashMap;
//import java.util.Map;
//import java.util.concurrent.ConcurrentHashMap;
//
//import org.slf4j.Logger;
//import org.slf4j.LoggerFactory;
//import org.springframework.beans.factory.annotation.Autowired;
//import org.springframework.kafka.core.KafkaTemplate;
//import org.springframework.messaging.simp.SimpMessagingTemplate;
//import org.springframework.web.bind.annotation.RestController;
//
//import com.demo.dto.MigrationProgress;
//import com.fasterxml.jackson.core.JsonProcessingException;
//import com.fasterxml.jackson.databind.ObjectMapper;
//
//@RestController
//public class MigrationProgressController {
//
//    private static final Logger logger = LoggerFactory.getLogger(MigrationProgressController.class);
//
//    private static final String PROGRESS_TOPIC = "migration-progress";
//    private static final String WEBSOCKET_TOPIC = "/topic/migration-progress";
//
//    private final KafkaTemplate<String, String> kafkaTemplate;
//    private final SimpMessagingTemplate messagingTemplate;
//    private final ObjectMapper objectMapper;
//
//    // Track current totals for each collection being migrated
//    private final ConcurrentHashMap<String, Integer> currentTotals = new ConcurrentHashMap<>();
//    // Track start times for each migration to calculate duration
//    private final ConcurrentHashMap<String, Long> startTimes = new ConcurrentHashMap<>();
//
//    @Autowired
//    public MigrationProgressController(KafkaTemplate<String, String> kafkaTemplate,
//                                      SimpMessagingTemplate messagingTemplate,
//                                      ObjectMapper objectMapper) {
//        this.kafkaTemplate = kafkaTemplate;
//        this.messagingTemplate = messagingTemplate;
//        this.objectMapper = objectMapper;
//    }
//
//    /**
//     * Send progress update for migration - Updated to match DataTransferService signature
//     */
//    public void sendProgressUpdate(String database, String collection, 
//                                  int transferred, int total, int currentTotal,
//                                  String status, String operationType, 
//                                  int changeCount, Map<String, Object> details,
//                                  long durationMs, long speed) {
//        
//        String collectionKey = database + "." + collection;
//        
//        // Update current total if provided
//        if (currentTotal >= 0) {
//            currentTotals.put(collectionKey, currentTotal);
//        } else {
//            // Get current total from storage if not provided
//            currentTotal = currentTotals.getOrDefault(collectionKey, total);
//        }
//
//        // Handle duration calculation - ensure we're using milliseconds
//        long actualDurationMs = durationMs;
//        
//        // If duration is not provided but we have a start time, calculate it
//        if (durationMs == 0 && transferred > 0) {
//            Long startTime = startTimes.get(collectionKey);
//            if (startTime != null) {
//                actualDurationMs = System.currentTimeMillis() - startTime;
//            }
//        }
//        
//        // If this is the start of migration, record the start time
//        if ("STARTED".equals(status) || "INITIALIZED".equals(status)) {
//            startTimes.put(collectionKey, System.currentTimeMillis());
//        }
//        
//        // If migration is completed, remove the start time
//        if ("COMPLETED".equals(status)) {
//            startTimes.remove(collectionKey);
//        }
//
//        // Use the full constructor that matches your MigrationProgress class
//        MigrationProgress progress = new MigrationProgress(
//            database, 
//            collection, 
//            transferred, 
//            total, 
//            currentTotal,
//            status, 
//            operationType, 
//            changeCount, 
//            details, 
//            actualDurationMs, // Use the actual duration in milliseconds
//            null, 
//            speed
//        );
//
//        // Send to Kafka
//        try {
//            String json = objectMapper.writeValueAsString(progress);
//            kafkaTemplate.send(PROGRESS_TOPIC, json);
//        } catch (JsonProcessingException e) {
//            logger.error("[ERROR] Failed to serialize progress for Kafka: {}", e.getMessage());
//        }
//
//        // Send via WebSocket
//        try {
//            messagingTemplate.convertAndSend(WEBSOCKET_TOPIC, progress);
//        } catch (Exception e) {
//            logger.error("[ERROR] Failed to send progress via WebSocket: {}", e.getMessage());
//        }
//
//        logger.info("[PROGRESS] {}.{}: {}/{}/{} ({}), {}ms, {}/s", 
//                   database, collection, transferred, total, currentTotal, 
//                   status, actualDurationMs, speed);
//    }
//
//    /**
//     * Overloaded method for simpler calls from DataTransferService
//     */
//    public void sendProgressUpdate(String database, String collection, 
//                                  int transferred, int total, String status) {
//        String collectionKey = database + "." + collection;
//        int currentTotal = currentTotals.getOrDefault(collectionKey, total);
//        
//        // Calculate duration in milliseconds based on start time
//        long durationMs = 0L;
//        Long startTime = startTimes.get(collectionKey);
//        if (startTime != null && transferred > 0) {
//            durationMs = System.currentTimeMillis() - startTime;
//        }
//        
//        // Calculate speed (documents per second)
//        long speed = 0L;
//        if (durationMs > 0) {
//            speed = (transferred * 1000L) / durationMs;
//        }
//        
//        // If this is the start of migration, record the start time
//        if ("STARTED".equals(status)) {
//            startTimes.put(collectionKey, System.currentTimeMillis());
//        }
//        
//        sendProgressUpdate(
//            database, collection, 
//            transferred, total, currentTotal,
//            status, "MIGRATION", 
//            0, null, durationMs, speed
//        );
//    }
//
//    /**
//     * Send initial document count for a collection
//     */
//    public void sendInitialCount(String database, String collection, int initialCount) {
//        String collectionKey = database + "." + collection;
//        currentTotals.put(collectionKey, initialCount);
//        startTimes.put(collectionKey, System.currentTimeMillis()); // Record start time
//        
//        Map<String, Object> details = new HashMap<>();
//        details.put("event", "initial_count");
//        details.put("initialCount", initialCount);
//
//        sendProgressUpdate(
//            database, collection, 
//            0, initialCount, initialCount,
//            "INITIALIZED", "MIGRATION", 
//            0, details, 0L, 0L
//        );
//    }
//
//    /**
//     * Update current total for a collection
//     */
//    public void updateCurrentTotal(String database, String collection, int newTotal) {
//        String collectionKey = database + "." + collection;
//        currentTotals.put(collectionKey, newTotal);
//    }
//
//    /**
//     * Send insert event during CDC - Updated to match DataTransferService usage
//     */
//    public void sendInsertEvent(String database, String collection, 
//                               int transferred, int currentTotal, int insertCount) {
//        Map<String, Object> details = new HashMap<>();
//        details.put("event", "insert");
//        details.put("insertCount", insertCount);
//        details.put("operation", "CDC");
//
//        // Calculate duration in milliseconds based on start time
//        String collectionKey = database + "." + collection;
//        long durationMs = 0L;
//        Long startTime = startTimes.get(collectionKey);
//        if (startTime != null) {
//            durationMs = System.currentTimeMillis() - startTime;
//        }
//        
//        // Calculate speed (documents per second)
//        long speed = 0L;
//        if (durationMs > 0) {
//            speed = (transferred * 1000L) / durationMs;
//        }
//
//        sendProgressUpdate(
//            database, collection, 
//            transferred, currentTotal, currentTotal,
//            "CDC_INSERT", "CDC", 
//            insertCount, details, durationMs, speed
//        );
//    }
//
//    /**
//     * Send delete event during CDC - Updated to match DataTransferService usage
//     */
//    public void sendDeleteEvent(String database, String collection, 
//                               int transferred, int currentTotal, int deleteCount) {
//        Map<String, Object> details = new HashMap<>();
//        details.put("event", "delete");
//        details.put("deleteCount", deleteCount);
//        details.put("operation", "CDC");
//
//        // Calculate duration in milliseconds based on start time
//        String collectionKey = database + "." + collection;
//        long durationMs = 0L;
//        Long startTime = startTimes.get(collectionKey);
//        if (startTime != null) {
//            durationMs = System.currentTimeMillis() - startTime;
//        }
//        
//        // Calculate speed (documents per second)
//        long speed = 0L;
//        if (durationMs > 0) {
//            speed = (transferred * 1000L) / durationMs;
//        }
//
//        sendProgressUpdate(
//            database, collection, 
//            transferred, currentTotal, currentTotal,
//            "CDC_DELETE", "CDC", 
//            deleteCount, details, durationMs, speed
//        );
//    }
//
//    /**
//     * Send drop event notification - Updated to match DataTransferService usage
//     */
//    public void sendDropEvent(String database, String collection, 
//                             String droppedCollection, int deletedCount) {
//        Map<String, Object> details = new HashMap<>();
//        details.put("event", "drop");
//        details.put("droppedCollection", droppedCollection);
//        details.put("deletedCount", deletedCount);
//        details.put("operation", "DROP_EVENT");
//
//        String collectionKey = database + "." + collection;
//        int currentTotal = currentTotals.getOrDefault(collectionKey, 0);
//
//        sendProgressUpdate(
//            database, collection, 
//            0, currentTotal, currentTotal,
//            "COLLECTION_DROPPED", "DROP", 
//            deletedCount, details, 0L, 0L
//        );
//    }
//
//    /**
//     * Send completion event with duration and speed - Updated to match DataTransferService usage
//     */
//    public void sendCompletionEvent(String database, String collection, 
//                                   int totalTransferred, long durationMs, long speed) {
//        Map<String, Object> details = new HashMap<>();
//        details.put("event", "completion");
//        details.put("durationMs", durationMs);
//        details.put("speed", speed);
//        details.put("documentsPerSecond", speed);
//
//        sendProgressUpdate(
//            database, collection, 
//            totalTransferred, totalTransferred, totalTransferred,
//            "COMPLETED", "MIGRATION", 
//            0, details, durationMs, speed
//        );
//
//        // Clean up tracking for this collection
//        String collectionKey = database + "." + collection;
//        currentTotals.remove(collectionKey);
//        startTimes.remove(collectionKey);
//    }
//
//    /**
//     * Send error event
//     */
//    public void sendErrorEvent(String database, String collection, 
//                              String errorMessage, String errorType) {
//        Map<String, Object> details = new HashMap<>();
//        details.put("event", "error");
//        details.put("errorMessage", errorMessage);
//        details.put("errorType", errorType);
//
//        String collectionKey = database + "." + collection;
//        int currentTotal = currentTotals.getOrDefault(collectionKey, 0);
//
//        sendProgressUpdate(
//            database, collection, 
//            0, currentTotal, currentTotal,
//            "ERROR", "MIGRATION", 
//            0, details, 0L, 0L
//        );
//    }
//
//    /**
//     * Send connection lost event
//     */
//    public void sendConnectionLostEvent(String database, String collection, 
//                                       int currentTransferred) {
//        Map<String, Object> details = new HashMap<>();
//        details.put("event", "connection_lost");
//        details.put("reconnecting", true);
//
//        String collectionKey = database + "." + collection;
//        int currentTotal = currentTotals.getOrDefault(collectionKey, 0);
//
//        sendProgressUpdate(
//            database, collection, 
//            currentTransferred, currentTotal, currentTotal,
//            "CONNECTION_LOST", "MIGRATION", 
//            0, details, 0L, 0L
//        );
//    }
//
//    /**
//     * Send connection restored event
//     */
//    public void sendConnectionRestoredEvent(String database, String collection, 
//                                           int currentTransferred) {
//        Map<String, Object> details = new HashMap<>();
//        details.put("event", "connection_restored");
//        details.put("reconnected", true);
//
//        String collectionKey = database + "." + collection;
//        int currentTotal = currentTotals.getOrDefault(collectionKey, 0);
//
//        sendProgressUpdate(
//            database, collection, 
//            currentTransferred, currentTotal, currentTotal,
//            "RESUMED", "MIGRATION", 
//            0, details, 0L, 0L
//        );
//    }
//
//    /**
//     * Get current total for a collection
//     */
//    public int getCurrentTotal(String database, String collection) {
//        String collectionKey = database + "." + collection;
//        return currentTotals.getOrDefault(collectionKey, 0);
//    }
//
//    /**
//     * Reset tracking for a collection
//     */
//    public void resetCollection(String database, String collection) {
//        String collectionKey = database + "." + collection;
//        currentTotals.remove(collectionKey);
//        startTimes.remove(collectionKey);
//    }
//    
// // Add this method to your MigrationProgressController class
//    public void sendCdcEvent(String database, String collection, 
//                            String eventType, String documentId, 
//                            Map<String, Object> data) {
//        try {
//            Map<String, Object> cdcEvent = new HashMap<>();
//            cdcEvent.put("eventType", eventType);
//            cdcEvent.put("database", database);
//            cdcEvent.put("collection", collection);
//            cdcEvent.put("documentId", documentId);
//            cdcEvent.put("timestamp", System.currentTimeMillis());
//            cdcEvent.put("data", data);
//            
//            // Send to the topic your frontend is listening to
//            messagingTemplate.convertAndSend("/topic/cdc-events", cdcEvent);
//            
//            logger.info("[CDC] {}.{}: {} - {}", database, collection, eventType, documentId);
//        } catch (Exception e) {
//            logger.error("[ERROR] Failed to send CDC event: {}", e.getMessage());
//        }
//    }
//    
//}
//

//cdc

//package com.demo.controller;
//
//import java.util.HashMap;
//import java.util.Map;
//import java.util.concurrent.ConcurrentHashMap;
//
//import org.slf4j.Logger;
//import org.slf4j.LoggerFactory;
//import org.springframework.beans.factory.annotation.Autowired;
//import org.springframework.kafka.core.KafkaTemplate;
//import org.springframework.messaging.simp.SimpMessagingTemplate;
//import org.springframework.web.bind.annotation.GetMapping;
//import org.springframework.web.bind.annotation.RestController;
//
//import com.demo.dto.MigrationProgress;
//import com.fasterxml.jackson.core.JsonProcessingException;
//import com.fasterxml.jackson.databind.ObjectMapper;
//
//@RestController
//public class MigrationProgressController {
//	
//	// ▼▼▼ ADD THIS TEST METHOD ▼▼▼
//	@GetMapping("/test-drop")
//	public String testDropEvent() {
//	    // Test with actual values that match your setup
//	    String database = "your-database-name";      // Replace with your actual DB name
//	    String collection = "your-collection-name";  // Replace with your actual collection name
//	    String droppedCollection = "products";       // The collection being dropped
//	    int deletedCount = 15;                       // Simulate 15 documents deleted
//	    
//	    sendDropEvent(database, collection, droppedCollection, deletedCount);
//	    
//	    return "Test drop event sent! Check frontend and backend logs.";
//	}
//	// ▲▲▲ END OF TEST METHOD ▲▲▲
//
//    private static final Logger logger = LoggerFactory.getLogger(MigrationProgressController.class);
//
//    private static final String PROGRESS_TOPIC = "migration-progress";
//    private static final String WEBSOCKET_TOPIC = "/topic/migration-progress";
//
//    private final KafkaTemplate<String, String> kafkaTemplate;
//    private final SimpMessagingTemplate messagingTemplate;
//    private final ObjectMapper objectMapper;
//
//    // Track current totals for each collection being migrated
//    private final ConcurrentHashMap<String, Integer> currentTotals = new ConcurrentHashMap<>();
//    // Track start times for each migration to calculate duration
//    private final ConcurrentHashMap<String, Long> startTimes = new ConcurrentHashMap<>();
//
//    @Autowired
//    public MigrationProgressController(KafkaTemplate<String, String> kafkaTemplate,
//                                      SimpMessagingTemplate messagingTemplate,
//                                      ObjectMapper objectMapper) {
//        this.kafkaTemplate = kafkaTemplate;
//        this.messagingTemplate = messagingTemplate;
//        this.objectMapper = objectMapper;
//    }
//
//    /**
//     * Send progress update for migration - Updated to match DataTransferService signature
//     */
//    public void sendProgressUpdate(String database, String collection, 
//                                  int transferred, int total, int currentTotal,
//                                  String status, String operationType, 
//                                  int changeCount, Map<String, Object> details,
//                                  long durationMs, long speed) {
//        
//        String collectionKey = database + "." + collection;
//        
//        // Update current total if provided
//        if (currentTotal >= 0) {
//            currentTotals.put(collectionKey, currentTotal);
//        } else {
//            // Get current total from storage if not provided
//            currentTotal = currentTotals.getOrDefault(collectionKey, total);
//        }
//
//        // Handle duration calculation - ensure we're using milliseconds
//        long actualDurationMs = durationMs;
//        
//        // If duration is not provided but we have a start time, calculate it
//        if (durationMs == 0 && transferred > 0) {
//            Long startTime = startTimes.get(collectionKey);
//            if (startTime != null) {
//                actualDurationMs = System.currentTimeMillis() - startTime;
//            }
//        }
//        
//        // If this is the start of migration, record the start time
//        if ("STARTED".equals(status) || "INITIALIZED".equals(status)) {
//            startTimes.put(collectionKey, System.currentTimeMillis());
//        }
//        
//        // If migration is completed, remove the start time
//        if ("COMPLETED".equals(status)) {
//            startTimes.remove(collectionKey);
//        }
//
//        // Use the full constructor that matches your MigrationProgress class
//        MigrationProgress progress = new MigrationProgress(
//            database, 
//            collection, 
//            transferred, 
//            total, 
//            currentTotal,
//            status, 
//            operationType, 
//            changeCount, 
//            details, 
//            actualDurationMs, // Use the actual duration in milliseconds
//            null, 
//            speed
//        );
//
//        // Send to Kafka
//        try {
//            String json = objectMapper.writeValueAsString(progress);
//            kafkaTemplate.send(PROGRESS_TOPIC, json);
//        } catch (JsonProcessingException e) {
//            logger.error("[ERROR] Failed to serialize progress for Kafka: {}", e.getMessage());
//        }
//
//        // Send via WebSocket
//        try {
//            messagingTemplate.convertAndSend(WEBSOCKET_TOPIC, progress);
//        } catch (Exception e) {
//            logger.error("[ERROR] Failed to send progress via WebSocket: {}", e.getMessage());
//        }
//
//        logger.info("[PROGRESS] {}.{}: {}/{}/{} ({}), {}ms, {}/s", 
//                   database, collection, transferred, total, currentTotal, 
//                   status, actualDurationMs, speed);
//    }
//
//    /**
//     * Overloaded method for simpler calls from DataTransferService
//     */
//    public void sendProgressUpdate(String database, String collection, 
//                                  int transferred, int total, String status) {
//        String collectionKey = database + "." + collection;
//        int currentTotal = currentTotals.getOrDefault(collectionKey, total);
//        
//        // Calculate duration in milliseconds based on start time
//        long durationMs = 0L;
//        Long startTime = startTimes.get(collectionKey);
//        if (startTime != null && transferred > 0) {
//            durationMs = System.currentTimeMillis() - startTime;
//        }
//        
//        // Calculate speed (documents per second)
//        long speed = 0L;
//        if (durationMs > 0) {
//            speed = (transferred * 1000L) / durationMs;
//        }
//        
//        // If this is the start of migration, record the start time
//        if ("STARTED".equals(status)) {
//            startTimes.put(collectionKey, System.currentTimeMillis());
//        }
//        
//        sendProgressUpdate(
//            database, collection, 
//            transferred, total, currentTotal,
//            status, "MIGRATION", 
//            0, null, durationMs, speed
//        );
//    }
//
//    /**
//     * Send initial document count for a collection
//     */
//    public void sendInitialCount(String database, String collection, int initialCount) {
//        String collectionKey = database + "." + collection;
//        currentTotals.put(collectionKey, initialCount);
//        startTimes.put(collectionKey, System.currentTimeMillis()); // Record start time
//        
//        Map<String, Object> details = new HashMap<>();
//        details.put("event", "initial_count");
//        details.put("initialCount", initialCount);
//
//        sendProgressUpdate(
//            database, collection, 
//            0, initialCount, initialCount,
//            "INITIALIZED", "MIGRATION", 
//            0, details, 0L, 0L
//        );
//    }
//
//    /**
//     * Update current total for a collection
//     */
//    public void updateCurrentTotal(String database, String collection, int newTotal) {
//        String collectionKey = database + "." + collection;
//        currentTotals.put(collectionKey, newTotal);
//    }
//
//    /**
//     * Send insert event during CDC - Updated to match DataTransferService usage
//     */
//    public void sendInsertEvent(String database, String collection, 
//                               int transferred, int currentTotal, int insertCount) {
//        Map<String, Object> details = new HashMap<>();
//        details.put("event", "insert");
//        details.put("insertCount", insertCount);
//        details.put("operation", "CDC");
//
//        // Calculate duration in milliseconds based on start time
//        String collectionKey = database + "." + collection;
//        long durationMs = 0L;
//        Long startTime = startTimes.get(collectionKey);
//        if (startTime != null) {
//            durationMs = System.currentTimeMillis() - startTime;
//        }
//        
//        // Calculate speed (documents per second)
//        long speed = 0L;
//        if (durationMs > 0) {
//            speed = (transferred * 1000L) / durationMs;
//        }
//
//        sendProgressUpdate(
//            database, collection, 
//            transferred, currentTotal, currentTotal,
//            "CDC_INSERT", "CDC", 
//            insertCount, details, durationMs, speed
//        );
//    }
//
//    /**
//     * Send delete event during CDC - Updated to match DataTransferService usage
//     */
//    public void sendDeleteEvent(String database, String collection, 
//                               int transferred, int currentTotal, int deleteCount) {
//        Map<String, Object> details = new HashMap<>();
//        details.put("event", "delete");
//        details.put("deleteCount", deleteCount);
//        details.put("operation", "CDC");
//
//        // Calculate duration in milliseconds based on start time
//        String collectionKey = database + "." + collection;
//        long durationMs = 0L;
//        Long startTime = startTimes.get(collectionKey);
//        if (startTime != null) {
//            durationMs = System.currentTimeMillis() - startTime;
//        }
//        
//        // Calculate speed (documents per second)
//        long speed = 0L;
//        if (durationMs > 0) {
//            speed = (transferred * 1000L) / durationMs;
//        }
//
//        sendProgressUpdate(
//            database, collection, 
//            transferred, currentTotal, currentTotal,
//            "CDC_DELETE", "CDC", 
//            deleteCount, details, durationMs, speed
//        );
//    }
//
//    // ▼▼▼ ADD THESE NEW METHODS FOR CDC EVENTS ▼▼▼
//
//    /**
//     * Send insert event during CDC with document data for frontend CDC events
//     */
//    public void sendInsertEventWithData(String database, String collection, 
//                                       int transferred, int currentTotal, int insertCount,
//                                       String documentId, Map<String, Object> documentData) {
//        // First, call your existing progress logic
//        sendInsertEvent(database, collection, transferred, currentTotal, insertCount);
//        
//        // Then send CDC event to frontend
//        sendCdcEvent(database, collection, "INSERT", documentId, documentData);
//    }
//
//    /**
//     * Send delete event during CDC with document data for frontend CDC events
//     */
//    public void sendDeleteEventWithData(String database, String collection, 
//                                       int transferred, int currentTotal, int deleteCount,
//                                       String documentId, Map<String, Object> documentData) {
//        // First, call your existing progress logic
//        sendDeleteEvent(database, collection, transferred, currentTotal, deleteCount);
//        
//        // Then send CDC event to frontend
//        sendCdcEvent(database, collection, "DELETE", documentId, documentData);
//    }
//
//    /**
//     * Send CDC event to frontend via WebSocket
//     */
//    public void sendCdcEvent(String database, String collection, 
//                            String eventType, String documentId, 
//                            Map<String, Object> data) {
//        try {
//            Map<String, Object> cdcEvent = new HashMap<>();
//            cdcEvent.put("eventType", eventType);
//            cdcEvent.put("database", database);
//            cdcEvent.put("collection", collection);
//            cdcEvent.put("documentId", documentId);
//            cdcEvent.put("timestamp", System.currentTimeMillis());
//            cdcEvent.put("data", data);
//            
//            // Send to the topic your frontend is listening to
//            messagingTemplate.convertAndSend("/topic/cdc-events", cdcEvent);
//            
//            logger.info("[CDC] {}.{}: {} - {}", database, collection, eventType, documentId);
//        } catch (Exception e) {
//            logger.error("[ERROR] Failed to send CDC event: {}", e.getMessage());
//        }
//    }
//
//    // ▲▲▲ END OF NEW CDC METHODS ▲▲▲
//
//    /**
//     * Send drop event notification - Updated to match DataTransferService usage
//     */
////    public void sendDropEvent(String database, String collection, 
////                             String droppedCollection, int deletedCount) {
////        Map<String, Object> details = new HashMap<>();
////        details.put("event", "drop");
////        details.put("droppedCollection", droppedCollection);
////        details.put("deletedCount", deletedCount);
////        details.put("operation", "DROP_EVENT");
////
////        String collectionKey = database + "." + collection;
////        int currentTotal = currentTotals.getOrDefault(collectionKey, 0);
////
////        sendProgressUpdate(
////            database, collection, 
////            0, currentTotal, currentTotal,
////            "COLLECTION_DROPPED", "DROP", 
////            deletedCount, details, 0L, 0L
////        );
////    }
//    
//    public void sendDropEvent(String database, String collection, 
//            String droppedCollection, int deletedCount) {
//
//// 1. Send progress update (for migration progress UI)
//Map<String, Object> details = new HashMap<>();
//details.put("event", "drop");
//details.put("droppedCollection", droppedCollection);
//details.put("deletedCount", deletedCount);
//details.put("operation", "DROP_EVENT");
//
//sendProgressUpdate(
//database, collection, 
//0, 0, 0,
//"COLLECTION_DROPPED", "DROP", 
//deletedCount, details, 0L, 0L
//);
//
//// 2. Send CDC event to frontend (IMPORTANT - this is what frontend sees)
//try {
//Map<String, Object> cdcEvent = new HashMap<>();
//cdcEvent.put("eventType", "DROP_COLLECTION");
//cdcEvent.put("database", database);
//cdcEvent.put("collection", collection);
//cdcEvent.put("droppedCollection", droppedCollection);
//cdcEvent.put("deletedCount", deletedCount);
//cdcEvent.put("timestamp", System.currentTimeMillis());
//
//// Send to CDC topic that frontend is listening to
//messagingTemplate.convertAndSend("/topic/cdc-events", cdcEvent);
//
//logger.info("[DROP] Sent drop event for: {}, deleted: {} docs", 
//      droppedCollection, deletedCount);
//} catch (Exception e) {
//logger.error("[ERROR] Failed to send drop event via WebSocket: {}", e.getMessage());
//}
//}
//
//    /**
//     * Send completion event with duration and speed - Updated to match DataTransferService usage
//     */
//    public void sendCompletionEvent(String database, String collection, 
//                                   int totalTransferred, long durationMs, long speed) {
//        Map<String, Object> details = new HashMap<>();
//        details.put("event", "completion");
//        details.put("durationMs", durationMs);
//        details.put("speed", speed);
//        details.put("documentsPerSecond", speed);
//
//        sendProgressUpdate(
//            database, collection, 
//            totalTransferred, totalTransferred, totalTransferred,
//            "COMPLETED", "MIGRATION", 
//            0, details, durationMs, speed
//        );
//
//        // Clean up tracking for this collection
//        String collectionKey = database + "." + collection;
//        currentTotals.remove(collectionKey);
//        startTimes.remove(collectionKey);
//    }
//
//    /**
//     * Send error event
//     */
//    public void sendErrorEvent(String database, String collection, 
//                              String errorMessage, String errorType) {
//        Map<String, Object> details = new HashMap<>();
//        details.put("event", "error");
//        details.put("errorMessage", errorMessage);
//        details.put("errorType", errorType);
//
//        String collectionKey = database + "." + collection;
//        int currentTotal = currentTotals.getOrDefault(collectionKey, 0);
//
//        sendProgressUpdate(
//            database, collection, 
//            0, currentTotal, currentTotal,
//            "ERROR", "MIGRATION", 
//            0, details, 0L, 0L
//        );
//    }
//
//    /**
//     * Send connection lost event
//     */
//    public void sendConnectionLostEvent(String database, String collection, 
//                                       int currentTransferred) {
//        Map<String, Object> details = new HashMap<>();
//        details.put("event", "connection_lost");
//        details.put("reconnecting", true);
//
//        String collectionKey = database + "." + collection;
//        int currentTotal = currentTotals.getOrDefault(collectionKey, 0);
//
//        sendProgressUpdate(
//            database, collection, 
//            currentTransferred, currentTotal, currentTotal,
//            "CONNECTION_LOST", "MIGRATION", 
//            0, details, 0L, 0L
//        );
//    }
//
//    /**
//     * Send connection restored event
//     */
//    public void sendConnectionRestoredEvent(String database, String collection, 
//                                           int currentTransferred) {
//        Map<String, Object> details = new HashMap<>();
//        details.put("event", "connection_restored");
//        details.put("reconnected", true);
//
//        String collectionKey = database + "." + collection;
//        int currentTotal = currentTotals.getOrDefault(collectionKey, 0);
//
//        sendProgressUpdate(
//            database, collection, 
//            currentTransferred, currentTotal, currentTotal,
//            "RESUMED", "MIGRATION", 
//            0, details, 0L, 0L
//        );
//    }
//
//    /**
//     * Get current total for a collection
//     */
//    public int getCurrentTotal(String database, String collection) {
//        String collectionKey = database + "." + collection;
//        return currentTotals.getOrDefault(collectionKey, 0);
//    }
//
//    /**
//     * Reset tracking for a collection
//     */
//    public void resetCollection(String database, String collection) {
//        String collectionKey = database + "." + collection;
//        currentTotals.remove(collectionKey);
//        startTimes.remove(collectionKey);
//    }
//}


package com.demo.controller;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.messaging.simp.SimpMessagingTemplate;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

import com.demo.dto.MigrationProgress;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;

@RestController
public class MigrationProgressController {

    private static final Logger logger = LoggerFactory.getLogger(MigrationProgressController.class);

    private static final String PROGRESS_TOPIC = "migration-progress";
    private static final String WEBSOCKET_TOPIC = "/topic/migration-progress";
    private static final String CDC_TOPIC = "/topic/cdc-events";

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final SimpMessagingTemplate messagingTemplate;
    private final ObjectMapper objectMapper;

    private final ConcurrentHashMap<String, Integer> currentTotals = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, Long> startTimes = new ConcurrentHashMap<>();

    @Autowired
    public MigrationProgressController(KafkaTemplate<String, String> kafkaTemplate,
                                      SimpMessagingTemplate messagingTemplate,
                                      ObjectMapper objectMapper) {
        this.kafkaTemplate = kafkaTemplate;
        this.messagingTemplate = messagingTemplate;
        this.objectMapper = objectMapper;
    }

    // Test endpoint for drop events
    @GetMapping("/test-drop")
    public String testDropEvent() {
        String database = "your-database-name";
        String collection = "your-collection-name";
        String droppedCollection = "products";
        int deletedCount = 15;
        
        sendDropEvent(database, collection, droppedCollection, deletedCount);
        
        return "Test drop event sent! Check frontend and backend logs.";
    }

    /**
     * Send progress update for migration
     */
    public void sendProgressUpdate(String database, String collection, 
                                  int transferred, int total, int currentTotal,
                                  String status, String operationType, 
                                  int changeCount, Map<String, Object> details,
                                  long durationMs, long speed) {
        
        String collectionKey = database + "." + collection;
        
        if (currentTotal >= 0) {
            currentTotals.put(collectionKey, currentTotal);
        } else {
            currentTotal = currentTotals.getOrDefault(collectionKey, total);
        }

        long actualDurationMs = durationMs;
        
        if (durationMs == 0 && transferred > 0) {
            Long startTime = startTimes.get(collectionKey);
            if (startTime != null) {
                actualDurationMs = System.currentTimeMillis() - startTime;
            }
        }
        
        if ("STARTED".equals(status) || "INITIALIZED".equals(status)) {
            startTimes.put(collectionKey, System.currentTimeMillis());
        }
        
        if ("COMPLETED".equals(status)) {
            startTimes.remove(collectionKey);
        }

        MigrationProgress progress = new MigrationProgress(
            database, 
            collection, 
            transferred, 
            total, 
            currentTotal,
            status, 
            operationType, 
            changeCount, 
            details, 
            actualDurationMs,
            null, 
            speed
        );

        try {
            String json = objectMapper.writeValueAsString(progress);
            kafkaTemplate.send(PROGRESS_TOPIC, json);
        } catch (JsonProcessingException e) {
            logger.error("[ERROR] Failed to serialize progress for Kafka: {}", e.getMessage());
        }

        try {
            messagingTemplate.convertAndSend(WEBSOCKET_TOPIC, progress);
        } catch (Exception e) {
            logger.error("[ERROR] Failed to send progress via WebSocket: {}", e.getMessage());
        }

        logger.info("[PROGRESS] {}.{}: {}/{}/{} ({}), {}ms, {}/s", 
                   database, collection, transferred, total, currentTotal, 
                   status, actualDurationMs, speed);
    }

    /**
     * Overloaded method for simpler calls
     */
    public void sendProgressUpdate(String database, String collection, 
                                  int transferred, int total, String status) {
        String collectionKey = database + "." + collection;
        int currentTotal = currentTotals.getOrDefault(collectionKey, total);
        
        long durationMs = 0L;
        Long startTime = startTimes.get(collectionKey);
        if (startTime != null && transferred > 0) {
            durationMs = System.currentTimeMillis() - startTime;
        }
        
        long speed = 0L;
        if (durationMs > 0) {
            speed = (transferred * 1000L) / durationMs;
        }
        
        if ("STARTED".equals(status)) {
            startTimes.put(collectionKey, System.currentTimeMillis());
        }
        
        sendProgressUpdate(
            database, collection, 
            transferred, total, currentTotal,
            status, "MIGRATION", 
            0, null, durationMs, speed
        );
    }

    /**
     * Send initial document count for a collection
     */
    public void sendInitialCount(String database, String collection, int initialCount) {
        String collectionKey = database + "." + collection;
        currentTotals.put(collectionKey, initialCount);
        startTimes.put(collectionKey, System.currentTimeMillis());
        
        Map<String, Object> details = new HashMap<>();
        details.put("event", "initial_count");
        details.put("initialCount", initialCount);

        sendProgressUpdate(
            database, collection, 
            0, initialCount, initialCount,
            "INITIALIZED", "MIGRATION", 
            0, details, 0L, 0L
        );
    }

    /**
     * Update current total for a collection
     */
    public void updateCurrentTotal(String database, String collection, int newTotal) {
        String collectionKey = database + "." + collection;
        currentTotals.put(collectionKey, newTotal);
    }

    /**
     * Send insert event during CDC
     */
    public void sendInsertEvent(String database, String collection, 
                               int transferred, int currentTotal, int insertCount) {
        Map<String, Object> details = new HashMap<>();
        details.put("event", "insert");
        details.put("insertCount", insertCount);
        details.put("operation", "CDC");

        String collectionKey = database + "." + collection;
        long durationMs = 0L;
        Long startTime = startTimes.get(collectionKey);
        if (startTime != null) {
            durationMs = System.currentTimeMillis() - startTime;
        }
        
        long speed = 0L;
        if (durationMs > 0) {
            speed = (transferred * 1000L) / durationMs;
        }

        sendProgressUpdate(
            database, collection, 
            transferred, currentTotal, currentTotal,
            "CDC_INSERT", "CDC", 
            insertCount, details, durationMs, speed
        );
    }

    /**
     * Send delete event during CDC
     */
    public void sendDeleteEvent(String database, String collection, 
                               int transferred, int currentTotal, int deleteCount) {
        Map<String, Object> details = new HashMap<>();
        details.put("event", "delete");
        details.put("deleteCount", deleteCount);
        details.put("operation", "CDC");

        String collectionKey = database + "." + collection;
        long durationMs = 0L;
        Long startTime = startTimes.get(collectionKey);
        if (startTime != null) {
            durationMs = System.currentTimeMillis() - startTime;
        }
        
        long speed = 0L;
        if (durationMs > 0) {
            speed = (transferred * 1000L) / durationMs;
        }

        sendProgressUpdate(
            database, collection, 
            transferred, currentTotal, currentTotal,
            "CDC_DELETE", "CDC", 
            deleteCount, details, durationMs, speed
        );
    }

    /**
     * Send insert event with data for frontend CDC events
     */
    public void sendInsertEventWithData(String database, String collection, 
                                       int transferred, int currentTotal, int insertCount,
                                       String documentId, Map<String, Object> documentData) {
        sendInsertEvent(database, collection, transferred, currentTotal, insertCount);
        sendCdcEvent(database, collection, "INSERT", documentId, documentData);
    }

    /**
     * Send delete event with data for frontend CDC events
     */
    public void sendDeleteEventWithData(String database, String collection, 
                                       int transferred, int currentTotal, int deleteCount,
                                       String documentId, Map<String, Object> documentData) {
        sendDeleteEvent(database, collection, transferred, currentTotal, deleteCount);
        sendCdcEvent(database, collection, "DELETE", documentId, documentData);
    }

    /**
     * Send drop event notification
     */
    public void sendDropEvent(String database, String collection, 
                             String droppedCollection, int deletedCount) {
        Map<String, Object> details = new HashMap<>();
        details.put("event", "drop");
        details.put("droppedCollection", droppedCollection);
        details.put("deletedCount", deletedCount);
        details.put("operation", "DROP_EVENT");

        sendProgressUpdate(
            database, collection, 
            0, 0, 0,
            "COLLECTION_DROPPED", "DROP", 
            deletedCount, details, 0L, 0L
        );

        sendCdcDropEvent(database, collection, droppedCollection, deletedCount);
    }

    /**
     * Send CDC drop event to frontend
     */
    private void sendCdcDropEvent(String database, String collection, 
                                 String droppedCollection, int deletedCount) {
        try {
            Map<String, Object> cdcEvent = new HashMap<>();
            cdcEvent.put("eventType", "DROP_COLLECTION");
            cdcEvent.put("database", database);
            cdcEvent.put("collection", collection);
            cdcEvent.put("droppedCollection", droppedCollection);
            cdcEvent.put("deletedCount", deletedCount);
            cdcEvent.put("timestamp", System.currentTimeMillis());
            cdcEvent.put("message", "Collection '" + droppedCollection + 
                             "' was dropped with " + deletedCount + " documents deleted");

            messagingTemplate.convertAndSend(CDC_TOPIC, cdcEvent);
            
            logger.info("[DROP_EVENT] {}.{}: Dropped '{}', deleted {} documents", 
                       database, collection, droppedCollection, deletedCount);
            
        } catch (Exception e) {
            logger.error("[ERROR] Failed to send CDC drop event: {}", e.getMessage());
        }
    }

    /**
     * Send CDC event to frontend
     */
    public void sendCdcEvent(String database, String collection, 
                            String eventType, String documentId, 
                            Map<String, Object> data) {
        try {
            Map<String, Object> cdcEvent = new HashMap<>();
            cdcEvent.put("eventType", eventType);
            cdcEvent.put("database", database);
            cdcEvent.put("collection", collection);
            cdcEvent.put("documentId", documentId);
            cdcEvent.put("timestamp", System.currentTimeMillis());
            cdcEvent.put("data", data);
            
            messagingTemplate.convertAndSend(CDC_TOPIC, cdcEvent);
            
            logger.info("[CDC] {}.{}: {} - {}", database, collection, eventType, documentId);
        } catch (Exception e) {
            logger.error("[ERROR] Failed to send CDC event: {}", e.getMessage());
        }
    }

    /**
     * Send completion event with duration and speed
     */
    public void sendCompletionEvent(String database, String collection, 
                                   int totalTransferred, long durationMs, long speed) {
        Map<String, Object> details = new HashMap<>();
        details.put("event", "completion");
        details.put("durationMs", durationMs);
        details.put("speed", speed);
        details.put("documentsPerSecond", speed);

        sendProgressUpdate(
            database, collection, 
            totalTransferred, totalTransferred, totalTransferred,
            "COMPLETED", "MIGRATION", 
            0, details, durationMs, speed
        );

        String collectionKey = database + "." + collection;
        currentTotals.remove(collectionKey);
        startTimes.remove(collectionKey);
    }

    /**
     * Send error event
     */
    public void sendErrorEvent(String database, String collection, 
                              String errorMessage, String errorType) {
        Map<String, Object> details = new HashMap<>();
        details.put("event", "error");
        details.put("errorMessage", errorMessage);
        details.put("errorType", errorType);

        String collectionKey = database + "." + collection;
        int currentTotal = currentTotals.getOrDefault(collectionKey, 0);

        sendProgressUpdate(
            database, collection, 
            0, currentTotal, currentTotal,
            "ERROR", "MIGRATION", 
            0, details, 0L, 0L
        );
    }

    /**
     * Send connection lost event
     */
    public void sendConnectionLostEvent(String database, String collection, 
                                       int currentTransferred) {
        Map<String, Object> details = new HashMap<>();
        details.put("event", "connection_lost");
        details.put("reconnecting", true);

        String collectionKey = database + "." + collection;
        int currentTotal = currentTotals.getOrDefault(collectionKey, 0);

        sendProgressUpdate(
            database, collection, 
            currentTransferred, currentTotal, currentTotal,
            "CONNECTION_LOST", "MIGRATION", 
            0, details, 0L, 0L
        );
    }

    /**
     * Send connection restored event
     */
    public void sendConnectionRestoredEvent(String database, String collection, 
                                           int currentTransferred) {
        Map<String, Object> details = new HashMap<>();
        details.put("event", "connection_restored");
        details.put("reconnected", true);

        String collectionKey = database + "." + collection;
        int currentTotal = currentTotals.getOrDefault(collectionKey, 0);

        sendProgressUpdate(
            database, collection, 
            currentTransferred, currentTotal, currentTotal,
            "RESUMED", "MIGRATION", 
            0, details, 0L, 0L
        );
    }

    /**
     * Get current total for a collection
     */
    public int getCurrentTotal(String database, String collection) {
        String collectionKey = database + "." + collection;
        return currentTotals.getOrDefault(collectionKey, 0);
    }

    /**
     * Reset tracking for a collection
     */
    public void resetCollection(String database, String collection) {
        String collectionKey = database + "." + collection;
        currentTotals.remove(collectionKey);
        startTimes.remove(collectionKey);
    }
}
