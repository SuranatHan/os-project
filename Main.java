import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

public class Main {
    private static ConcurrentHashMap<String, Map<String, String>> processMap = new ConcurrentHashMap<>();
    private static Map<String, VirtualProcess> processes = new HashMap<>();
    private static int nextPid = 1;

    public static void main(String[] args) {
        Scanner sc = new Scanner(System.in);

        System.out.println("Distributed System Simulator");
        System.out.println("Commands: add | kill <pid> | list | exit");

        while (true) {
            System.out.print("> ");
            String line = sc.nextLine().trim();
            if (line.equals("add")) {
                String pid = String.valueOf(nextPid++);
                VirtualProcess p = new VirtualProcess(pid, "127.0.0.1", 6379, processMap);
                processes.put(pid, p);
                p.start();
                System.out.println("Created process " + pid);
            } else if (line.startsWith("kill")) {
                String[] parts = line.split(" ");
                if (parts.length == 2) {
                    String pid = parts[1];
                    VirtualProcess p = processes.remove(pid);
                    if (p != null) {
                        p.stopProcess();
                        processMap.remove(pid);
                        System.out.println("Killed process " + pid);
                    } else {
                        System.out.println("No such process: " + pid);
                    }
                } else {
                    System.out.println("Usage: kill <pid>");
                }
            } else if (line.equals("list")) {
                if (processes.isEmpty()) {
                    System.out.println("No running processes");
                } else {
                    System.out.println("Running processes: " + processes.keySet());
                }
            } else if (line.equals("exit")) {
                System.out.println("Shutting down...");
                for (VirtualProcess p : processes.values()) {
                    p.stopProcess();
                }
                processes.clear();
                break;
            } else {
                System.out.println("Unknown command: " + line);
            }
        }

        sc.close();
    }
}
