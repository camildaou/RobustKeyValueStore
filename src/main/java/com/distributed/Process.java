package com.distributed;

import akka.actor.AbstractActor;
import akka.actor.ActorRef;
import akka.event.Logging;
import akka.event.LoggingAdapter;

import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;

public class Process extends AbstractActor {
    private final LoggingAdapter log = Logging.getLogger(getContext().getSystem(), this);
    private final int processId;
    private final List<ActorRef> allProcesses;

    private int localValue = 0;  
    private int localTS = 0;     
    private int r = 0;            

    private boolean crashed = false;
    private boolean operationInProgress = false;
    private CompletableFuture<Object> currentOperationFuture = null;
    private int currentOperationR = 0;
    private int currentOperationType = 0; 
    private int currentWriteValue = 0;
    private int currentReadKey = 0;
    private int readValueToReturn = 0; 
    private boolean inReadWriteBackPhase = false; 
    
    
    private Map<Integer, Set<Response>> pendingResponses = new ConcurrentHashMap<>();
    private int majority;
    
    public Process(int processId, List<ActorRef> allProcesses) {
        this.processId = processId;
        this.allProcesses = new ArrayList<>();
        
        this.majority = 0;
    }
    
    
    public static class InitializeMessage {
        public final List<ActorRef> allProcesses;
        public InitializeMessage(List<ActorRef> allProcesses) {
            this.allProcesses = allProcesses;
        }
    }
    
    public static class CrashMessage {}
    public static class LaunchMessage {}
    
    public static class WriteRequest {
        public final int value;
        public final int timestamp;
        public WriteRequest(int value, int timestamp) {
            this.value = value;
            this.timestamp = timestamp;
        }
    }
    
    public static class ReadRequest {
        public final int sequenceNumber;
        public ReadRequest(int sequenceNumber) {
            this.sequenceNumber = sequenceNumber;
        }
    }
    
    public static class WriteAck {
        public final int value;
        public final int timestamp;
        public WriteAck(int value, int timestamp) {
            this.value = value;
            this.timestamp = timestamp;
        }
    }
    
    public static class ReadResponse {
        public final int value;
        public final int timestamp;
        public final int sequenceNumber;
        public ReadResponse(int value, int timestamp, int sequenceNumber) {
            this.value = value;
            this.timestamp = timestamp;
            this.sequenceNumber = sequenceNumber;
        }
    }
    
    private static class Response {
        public final int value;
        public final int timestamp;
        public final ActorRef sender;
        public final int processId;
        
        public Response(int value, int timestamp, ActorRef sender, int processId) {
            this.value = value;
            this.timestamp = timestamp;
            this.sender = sender;
            this.processId = processId;
        }
    }
    
    public static class PutOperation {
        public final int key;
        public final int value;
        public final CompletableFuture<String> future;
        
        public PutOperation(int key, int value, CompletableFuture<String> future) {
            this.key = key;
            this.value = value;
            this.future = future;
        }
    }
    
    public static class GetOperation {
        public final int key;
        public final CompletableFuture<Integer> future;
        
        public GetOperation(int key, CompletableFuture<Integer> future) {
            this.key = key;
            this.future = future;
        }
    }
    
    @Override
    public Receive createReceive() {
        return receiveBuilder()
            .match(InitializeMessage.class, this::handleInitialize)
            .match(CrashMessage.class, this::handleCrash)
            .match(LaunchMessage.class, this::handleLaunch)
            .match(WriteRequest.class, this::handleWriteRequest)
            .match(ReadRequest.class, this::handleReadRequest)
            .match(WriteAck.class, this::handleWriteAck)
            .match(ReadResponse.class, this::handleReadResponse)
            .match(PutOperation.class, this::handlePut)
            .match(GetOperation.class, this::handleGet)
            .build();
    }
    
    private void handleInitialize(InitializeMessage msg) {
        
        allProcesses.clear();
        for (ActorRef process : msg.allProcesses) {
            if (!process.equals(getSelf())) {
                allProcesses.add(process);
            }
        }
        majority = (msg.allProcesses.size() / 2) + 1;
    }
    
    private void handleCrash(CrashMessage msg) {
        crashed = true;
    }
    
    private void handleLaunch(LaunchMessage msg) {
        if (crashed) return;
    }
    
    private int extractProcessId(ActorRef actorRef) {
        String path = actorRef.path().name();
        if (path.startsWith("Process-")) {
            return Integer.parseInt(path.substring(8));
        }
        return -1;
    }
    
    
    private void handlePut(PutOperation op) {
        if (crashed || operationInProgress) {
            op.future.completeExceptionally(new IllegalStateException("Process crashed or operation in progress"));
            return;
        }
        
        operationInProgress = true;
        currentOperationType = 1;
        currentWriteValue = op.value;
        currentOperationFuture = new CompletableFuture<>();
        
        
        r++;
        currentOperationR = r;
        pendingResponses.put(r, ConcurrentHashMap.newKeySet());
        
        
        pendingResponses.get(r).add(new Response(localValue, localTS, getSelf(), processId));
        
        ReadRequest readReq = new ReadRequest(r);
        for (ActorRef process : allProcesses) {
            process.tell(readReq, getSelf());
        }
        
        
        currentOperationFuture.thenAccept(result -> {
            op.future.complete((String) result);
            operationInProgress = false;
        });
        
        
        if (pendingResponses.get(r).size() >= majority) {
            checkReadQuorumForWrite();
        }
    }
    
    
    private void handleGet(GetOperation op) {
        if (crashed || operationInProgress) {
            op.future.completeExceptionally(new IllegalStateException("Process crashed or operation in progress"));
            return;
        }
        
        operationInProgress = true;
        currentOperationType = 2;
        currentReadKey = op.key;
        currentOperationFuture = new CompletableFuture<>();
        
        
        r++;
        currentOperationR = r;
        pendingResponses.put(r, ConcurrentHashMap.newKeySet());
        
        
        pendingResponses.get(r).add(new Response(localValue, localTS, getSelf(), processId));
        
        ReadRequest readReq = new ReadRequest(r);
        for (ActorRef process : allProcesses) {
            process.tell(readReq, getSelf());
        }
        
        
        currentOperationFuture.thenAccept(result -> {
            op.future.complete((Integer) result);
            operationInProgress = false;
        });
        
        
        if (pendingResponses.get(r).size() >= majority) {
            checkReadQuorumForRead();
        }
    }
    
    
    private void handleWriteRequest(WriteRequest req) {
        if (crashed) return;
        
        int senderId = extractProcessId(getSender());
        if (req.timestamp > localTS || (req.timestamp == localTS && senderId > processId)) {
            localValue = req.value;
            localTS = req.timestamp;
        }
        
        getSender().tell(new WriteAck(req.value, req.timestamp), getSelf());
    }
    
    
    private void handleReadRequest(ReadRequest req) {
        if (crashed) return;
        
        getSender().tell(new ReadResponse(localValue, localTS, req.sequenceNumber), getSelf());
    }
    
    
    private void handleWriteAck(WriteAck ack) {
        if (crashed) return;
        
        
        if (currentOperationR > 0) {
            Set<Response> responses = pendingResponses.get(currentOperationR);
            if (responses != null) {
                int senderId = extractProcessId(getSender());
                responses.add(new Response(ack.value, ack.timestamp, getSender(), senderId));
                
                if (currentOperationType == 1) {
                    
                    checkWriteQuorum();
                } else if (currentOperationType == 2 && inReadWriteBackPhase) {
                    
                    checkReadWriteBackQuorum();
                }
            }
        }
    }
    
    
    private void handleReadResponse(ReadResponse resp) {
        if (crashed) return;
        
        Set<Response> responses = pendingResponses.get(resp.sequenceNumber);
        if (responses != null) {
            int senderId = extractProcessId(getSender());
            responses.add(new Response(resp.value, resp.timestamp, getSender(), senderId));
            
            if (currentOperationType == 1) {
                
                checkReadQuorumForWrite();
            } else if (currentOperationType == 2) {
                
                checkReadQuorumForRead();
            }
        }
    }
    
    private void checkReadQuorumForWrite() {
        Set<Response> responses = pendingResponses.get(currentOperationR);
        if (responses != null && responses.size() >= majority) {
            
            int maxTS = -1;
            int maxProcessId = -1;
            for (Response resp : responses) {
                if (resp.timestamp > maxTS) {
                    maxTS = resp.timestamp;
                    maxProcessId = resp.processId;
                } else if (resp.timestamp == maxTS && resp.processId > maxProcessId) {
                    maxProcessId = resp.processId;
                }
            }
            
            
            int newTS = maxTS + 1;
            
            
            pendingResponses.put(currentOperationR, ConcurrentHashMap.newKeySet());
            WriteRequest writeReq = new WriteRequest(currentWriteValue, newTS);
            for (ActorRef process : allProcesses) {
                process.tell(writeReq, getSelf());
            }
            
            
            if (newTS > localTS || (newTS == localTS && processId > processId)) {
                localValue = currentWriteValue;
                localTS = newTS;
            }
            
            
            handleWriteAck(new WriteAck(currentWriteValue, newTS));
        }
    }
    
    private void checkWriteQuorum() {
        Set<Response> responses = pendingResponses.get(currentOperationR);
        if (responses != null && responses.size() >= majority) {
            
            if (currentOperationFuture != null) {
                currentOperationFuture.complete("ok");
                currentOperationFuture = null;
            }
        }
    }
    
    private void checkReadQuorumForRead() {
        Set<Response> responses = pendingResponses.get(currentOperationR);
        if (responses != null && responses.size() >= majority) {
            
            int maxTS = -1;
            int selectedValue = 0;
            int maxProcessId = -1;
            
            for (Response resp : responses) {
                if (resp.timestamp > maxTS) {
                    maxTS = resp.timestamp;
                    selectedValue = resp.value;
                    maxProcessId = resp.processId;
                } else if (resp.timestamp == maxTS && resp.processId > maxProcessId) {
                    selectedValue = resp.value;
                    maxProcessId = resp.processId;
                }
            }
            
            int vm = selectedValue;
            int tm = maxTS;
            
            
            readValueToReturn = vm;
            
            
            inReadWriteBackPhase = true;
            pendingResponses.put(currentOperationR, ConcurrentHashMap.newKeySet());
            WriteRequest writeReq = new WriteRequest(vm, tm);
            for (ActorRef process : allProcesses) {
                process.tell(writeReq, getSelf());
            }
            
            
            if (tm > localTS || (tm == localTS && maxProcessId > processId)) {
                localValue = vm;
                localTS = tm;
            }
            
            
            handleWriteAck(new WriteAck(vm, tm));
        }
    }
    
    private void checkReadWriteBackQuorum() {
        Set<Response> responses = pendingResponses.get(currentOperationR);
        if (responses != null && responses.size() >= majority) {
            
            if (currentOperationFuture != null) {
                currentOperationFuture.complete(readValueToReturn);
                currentOperationFuture = null;
            }
            inReadWriteBackPhase = false;
        }
    }
}
