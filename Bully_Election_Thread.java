import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPubSub;

public class Bully_Election_Thread extends Thread {
    private final String myPID;
    private String redisHost;    // Redis Server IP
    private int redisPort;       // Redis Server Port
    private ConcurrentHashMap<String, Map<String, String>> processMap;
    private volatile String currentBoss = null;
    private final AtomicBoolean electionInProgress = new AtomicBoolean(false);
    private final AtomicBoolean receivedOK = new AtomicBoolean(false);

    private static final long OK_WAIT_MS = 3000;          // เวลารอ OK
    private static final long COORDINATOR_WAIT_MS = 5000; // เวลารอ COORDINATOR

    public Bully_Election_Thread(String myPID, String redisHost, int redisPort,
                                ConcurrentHashMap<String, Map<String, String>> processMap) {
        this.myPID = myPID;
        this.redisHost = redisHost;
        this.redisPort = redisPort;
        this.processMap = processMap;
    }

    @Override
    public void run() {
        Thread subThread = new Thread(() -> {
            try (Jedis jedis = new Jedis(redisHost, redisPort)) {
                jedis.subscribe(new JedisPubSub() {
                    @Override
                    public void onMessage(String channel, String message) {
                        handleBullyMessage(message);
                    }
                }, "bully");
            } catch (Exception e) {
                e.printStackTrace();
            }
        }, "Bully-Subscriber");
        subThread.setDaemon(true);
        subThread.start();

        while (true) {
            try {
                ensureBoss();
                Thread.sleep(2000);
            } catch (InterruptedException e) {
                e.printStackTrace();
            }
        }
    }

    private void handleBullyMessage(String message) {
        try {
            // รูปแบบข้อความ:
            // type:ELECTION,from:123
            // type:OK,from:456,to:123
            // type:COORDINATOR,from:789
            String[] parts = message.split(",");
            String type = parts[0].split(":")[1];

            String from = null;
            String to = null;
            for (String p : parts) {
                String[] kv = p.split(":");
                if (kv.length == 2) {
                    if ("from".equals(kv[0])) from = kv[1];
                    if ("to".equals(kv[0])) to = kv[1];
                }
            }

            if ("ELECTION".equals(type)) {
                if (from == null) return;
                int fromPid = Integer.parseInt(from);
                int myPidVal = Integer.parseInt(myPID);

                if (myPidVal > fromPid && isProcessAlive(myPID)) {
                    publishBully("type:OK,from:" + myPID + ",to:" + from);
                    startElection("received ELECTION from lower PID " + from);
                }
            } else if ("OK".equals(type)) {
                if (to != null && to.equals(myPID)) {
                    receivedOK.set(true);
                }
            } else if ("COORDINATOR".equals(type)) {
                if (from == null) return;
                setBoss(from);
                electionInProgress.set(false);
            }
        } catch (Exception e) {
            e.printStackTrace();
        }
    }

    private void ensureBoss() {
        if (currentBoss == null || !isProcessAlive(currentBoss)) {
            startElection("no boss or boss not alive");
        }
    }

    public void startElection() {
        startElection("manual");
    }

    private void startElection(String reason) {
        if (!electionInProgress.compareAndSet(false, true)) {
            return;
        }

        System.out.println("[Bully] Start election (" + reason + ") by " + myPID);
        receivedOK.set(false);

        publishBully("type:ELECTION,from:" + myPID);

        new Thread(() -> {
            try {
                Thread.sleep(OK_WAIT_MS);
            } catch (InterruptedException ignored) {}

            if (!receivedOK.get()) {
                becomeCoordinator();
                electionInProgress.set(false);
            } else {
                long startWait = System.currentTimeMillis();
                while (System.currentTimeMillis() - startWait < COORDINATOR_WAIT_MS) {
                    if (currentBoss != null && isProcessAlive(currentBoss)) {
                        break;
                    }
                    try { Thread.sleep(200); } catch (InterruptedException ignored) {}
                }
                if (currentBoss == null || !isProcessAlive(currentBoss)) {
                    electionInProgress.set(false);
                    startElection("no COORDINATOR after OK wait");
                } else {
                    electionInProgress.set(false);
                }
            }
        }, "Bully-Waiter").start();
    }

    private void becomeCoordinator() {
        System.out.println("[Bully] I become COORDINATOR: " + myPID);
        setBoss(myPID);
        publishBully("type:COORDINATOR,from:" + myPID);
    }

    private void setBoss(String bossPid) {
        currentBoss = bossPid;

        for (String pid : processMap.keySet()) {
            Map<String, String> info = processMap.computeIfAbsent(pid, k -> new ConcurrentHashMap<>());
            if (pid.equals(bossPid)) {
                info.put("status", "boss");
            } else {
                info.put("status", "slave");
            }
        }
        processMap.computeIfAbsent(bossPid, k -> new ConcurrentHashMap<>()).put("status", "boss");
    }

    private boolean isProcessAlive(String pid) {
        Map<String, String> info = processMap.get(pid);
        if (info == null) return false;
        if (!"true".equals(info.get("alive"))) return false;

        String lastHb = info.get("lastHeartbeat");
        if (lastHb == null) return true;
        try {
            long ts = Long.parseLong(lastHb);
            return System.currentTimeMillis() - ts <= 20000;
        } catch (NumberFormatException e) {
            return true;
        }
    }

    private void publishBully(String msg) {
        try (Jedis jedis = new Jedis(redisHost, redisPort)) {
            jedis.publish("bully", msg);
        } catch (Exception e) {
            e.printStackTrace();
        }
    }
}