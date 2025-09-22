import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

public class VirtualProcess {
    private String pid;
    private String redisHost;
    private int redisPort;
    private ConcurrentHashMap<String, Map<String, String>> processMap;

    private Thread sender;
    private Thread listener;
    private Thread detector;
    private Thread bully;
    private Thread viewer;

    public VirtualProcess(String pid, String redisHost, int redisPort,
                          ConcurrentHashMap<String, Map<String, String>> processMap) {
        this.pid = pid;
        this.redisHost = redisHost;
        this.redisPort = redisPort;
        this.processMap = processMap;
    }

    public void start() {
        processMap.computeIfAbsent(pid, k -> new ConcurrentHashMap<>());
        processMap.get(pid).put("status", "slave");
        processMap.get(pid).put("alive", "true");
        processMap.get(pid).put("lastHeartbeat", String.valueOf(System.currentTimeMillis()));

        sender = new Heartbeat_Send_Thread(Integer.parseInt(pid), processMap, redisHost, redisPort);
        listener = new Heartbeat_Lis_Thread(redisHost, redisPort, processMap);
        detector = new Failure_Detector_Thread(processMap);
        bully = new Bully_Election_Thread(pid, redisHost, redisPort, processMap);
        viewer = new ProcessMapViewer_Thread(processMap);

        sender.start();
        listener.start();
        detector.start();
        bully.start();
        viewer.start();
    }

    public void stopProcess() {
        if (sender != null) sender.interrupt();
        if (listener != null) listener.interrupt();
        if (detector != null) detector.interrupt();
        if (bully != null) bully.interrupt();
        if (viewer != null) viewer.interrupt();
    }
}
