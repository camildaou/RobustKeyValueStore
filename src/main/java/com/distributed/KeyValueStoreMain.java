package com.distributed;

import akka.actor.ActorRef;
import akka.actor.ActorSystem;
import akka.actor.Props;

import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

public class KeyValueStoreMain {
    
    public static void main(String[] args) {
        
        int[] nValues = {3, 10, 100};
        int[] mValues = {3, 10, 100};
        int[] fValues = {1, 4, 49}; 
        
        for (int i = 0; i < nValues.length; i++) {
            int N = nValues[i];
            int f = fValues[i];
            
            for (int M : mValues) {
                System.out.println("Running experiment: N=" + N + ", f=" + f + ", M=" + M);                
                runExperiment(N, f, M);
                
                
                try {
                    Thread.sleep(2000);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        }
    }
    
    private static void runExperiment(int N, int f, int M) {
        ActorSystem system = ActorSystem.create("KeyValueStoreSystem");
        
        try {
            List<ActorRef> processes = new ArrayList<>();
            for (int i = 0; i < N; i++) {
                ActorRef process = system.actorOf(
                    Props.create(Process.class, i, new ArrayList<>()), 
                    "Process-" + i
                );
                processes.add(process);
            }
            
            for (int i = 0; i < N; i++) {
                processes.get(i).tell(new Process.InitializeMessage(processes), ActorRef.noSender());
            }
            
            
            Thread.sleep(500);
            
            
            List<Integer> processIndices = IntStream.range(0, N)
                .boxed()
                .collect(Collectors.toList());
            Collections.shuffle(processIndices);
            
            Set<Integer> crashedIndices = new HashSet<>();
            for (int i = 0; i < f && i < processIndices.size(); i++) {
                int idx = processIndices.get(i);
                crashedIndices.add(idx);
                processes.get(idx).tell(new Process.CrashMessage(), ActorRef.noSender());
            }
            
            System.out.println("Crashed processes: " + crashedIndices);
            
            
            Thread.sleep(500);
            
            
            List<CompletableFuture<Void>> operationFutures = new ArrayList<>();
            long experimentStartTime = System.currentTimeMillis();
            
            for (int i = 0; i < N; i++) {
                if (!crashedIndices.contains(i)) {
                    final int processId = i;
                    processes.get(i).tell(new Process.LaunchMessage(), ActorRef.noSender());
                    
                    
                    CompletableFuture<Void> processOps = CompletableFuture.runAsync(() -> {
                        try {
                            for (int j = 0; j < M; j++) {
                                int value = processId + (j * N);
                                CompletableFuture<String> putFuture = new CompletableFuture<>();
                                processes.get(processId).tell(
                                    new Process.PutOperation(1, value, putFuture), 
                                    ActorRef.noSender()
                                );
                                
                                
                                try {
                                    putFuture.get(30, TimeUnit.SECONDS);
                                } catch (Exception e) {
                                    System.err.println("Put operation failed for process " + processId + 
                                        ", iteration " + j + ": " + e.getMessage());
                                }
                                
                                
                                Thread.sleep(10);
                            }
                            
                            for (int j = 0; j < M; j++) {
                                CompletableFuture<Integer> getFuture = new CompletableFuture<>();
                                processes.get(processId).tell(
                                    new Process.GetOperation(1, getFuture), 
                                    ActorRef.noSender()
                                );
                                
                                
                                try {
                                    Integer result = getFuture.get(30, TimeUnit.SECONDS);
                                } catch (Exception e) {
                                    System.err.println("Get operation failed for process " + processId + 
                                        ", iteration " + j + ": " + e.getMessage());
                                }
                                
                                
                                Thread.sleep(10);
                            }
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }
                    });
                    
                    operationFutures.add(processOps);
                }
            }
            
            
            CompletableFuture.allOf(operationFutures.toArray(new CompletableFuture[0]))
                .get(5, TimeUnit.MINUTES);
            
            long experimentEndTime = System.currentTimeMillis();
            long totalLatency = experimentEndTime - experimentStartTime;
            
            int activeProcesses = N - crashedIndices.size();
            int operationsPerProcess = 2 * M; 
            
            System.out.println();
            System.out.println("Experiment completed:");
            System.out.println("Total computation time: " + totalLatency + " ms");
            System.out.println("Active processes: " + activeProcesses);
            System.out.println("Operations per process: " + operationsPerProcess + " (M puts + M gets)");
            
        } catch (Exception e) {
            System.err.println("Experiment failed: " + e.getMessage());
            e.printStackTrace();
        } finally {
            system.terminate();
            try {
                system.getWhenTerminated().toCompletableFuture().get(10, TimeUnit.SECONDS);
            } catch (Exception e) {
                
            }
        }
    }
}
