/*
Copyright
All materials provided to the students as part of this course is the property of respective authors. Publishing them to third-party (including websites) is prohibited. Students may save it for their personal use, indefinitely, including personal cloud storage spaces. Further, no assessments published as part of this course may be shared with anyone else. Violators of this copyright infringement may face legal actions in addition to the University disciplinary proceedings.
©2022, Joseph D’Silva; ©2024/2026, Bettina Kemme; ©2025, Olivier Michaud
*/
import java.io.*;
import java.util.*;
import java.util.concurrent.*;

// To get the process id.
import java.lang.management.*;

import org.apache.zookeeper.*;
import org.apache.zookeeper.ZooDefs.Ids;
import org.apache.zookeeper.KeeperException.Code;
import org.apache.zookeeper.data.Stat;

// Group 27.
//
// ZooKeeper model (see report for the diagram):
//   /dist27                      persistent  (created once with zkCli)
//   /dist27/manager              ephemeral   data = pid@host of the manager. Whoever creates it first is the manager.
//   /dist27/tasks                persistent  (created once with zkCli)
//   /dist27/tasks/task-N         persistent sequential, created by a client. data = serialized DistTask.
//                                            A worker overwrites the data with the partially computed task when its time slice expires.
//   /dist27/tasks/task-N/result  persistent, created by the worker that finishes the task. data = serialized completed DistTask.
//   /dist27/workers              persistent  (created once with zkCli)
//   /dist27/workers/<pid@host>   ephemeral, created by each worker. Its data is the worker's state / assignment:
//                                   "idle"       worker is free (written by the worker)
//                                   "task-N"     manager assigned task-N to this worker (written by the manager)
//                                   "preempted"  time slice expired, task state was saved, worker is free again,
//                                                and the task must be rescheduled (written by the worker)
//
// Threads:
//   - ZooKeeper EventThread runs every watcher/callback below. They only update in-memory state and hand work off; they never block.
//   - Manager: a "dispatcher" thread that sleeps (wait/notify, no polling) until there is both a pending task and an idle worker.
//   - Worker: a "compute" thread that runs one task at a time, plus a timer that interrupts it when the time slice expires.
public class DistProcess implements Watcher
{
    static final String ROOT = "/dist27";
    static final String MANAGER = ROOT + "/manager";
    static final String TASKS = ROOT + "/tasks";
    static final String WORKERS = ROOT + "/workers";

    static final String IDLE = "idle";
    static final String PREEMPTED = "preempted";

    // Length of a time slice, in milliseconds. Can be overridden with: ./runsrvr.sh <ms>
    static long TIMESLICE_MS = 2000;

    ZooKeeper zk;
    String zkServer, pinfo;
    boolean isManager = false;
    boolean initialized = false;

    // ---------------- Manager state (all guarded by "lock") ----------------
    final Object lock = new Object();
    final Deque<String> pendingTasks = new ArrayDeque<>();       // tasks waiting for a worker, oldest first
    final Set<String> knownTasks = new HashSet<>();               // every task znode we have seen and not yet seen deleted
    final Set<String> knownWorkers = new HashSet<>();             // every worker znode we are watching
    final Deque<String> idleWorkers = new ArrayDeque<>();         // workers that are free
    final Map<String, String> assignment = new HashMap<>();       // busy worker -> task it is running

    // ---------------- Worker state ----------------
    String myWorkerPath;
    volatile String currentTask = null;                           // task this worker is running (null if idle)
    final BlockingQueue<Job> jobs = new LinkedBlockingQueue<>();  // hand-off from the EventThread to the compute thread
    Thread computeThread;
    final ScheduledExecutorService sliceTimer = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "slice-timer"); t.setDaemon(true); return t;
    });
    final Object sliceLock = new Object();
    Job runningJob = null;                                        // job inside compute() right now, guarded by sliceLock

    static class Job
    {
        final String taskName; final DistTask task;
        Job(String taskName, DistTask task) { this.taskName = taskName; this.task = task; }
    }

    DistProcess(String zkhost)
    {
        zkServer = zkhost;
        pinfo = ManagementFactory.getRuntimeMXBean().getName();
        System.out.println("DISTAPP : ZK Connection information : " + zkServer);
        System.out.println("DISTAPP : Process information : " + pinfo);
    }

    void startProcess() throws IOException
    {
        zk = new ZooKeeper(zkServer, 10000, this); // connect to ZK.
    }

    // Called once, from the EventThread, when we first connect.
    void initialize()
    {
        try
        {
            // Try to become the manager. This is the one synchronous call we keep: it is fast and happens once at start-up.
            zk.create(MANAGER, pinfo.getBytes(), Ids.OPEN_ACL_UNSAFE, CreateMode.EPHEMERAL);
            isManager = true;
        }
        catch (KeeperException.NodeExistsException nee) { isManager = false; }
        catch (KeeperException | InterruptedException e) { System.out.println("DISTAPP : initialize failed : " + e); return; }

        System.out.println("DISTAPP : Role : I will be functioning as " + (isManager ? "manager" : "worker"));

        if (isManager) startManager();
        else startWorker();
    }

    // =====================================================================================
    //                                       MANAGER
    // =====================================================================================

    void startManager()
    {
        Thread dispatcher = new Thread(this::dispatchLoop, "dispatcher");
        dispatcher.setDaemon(true);
        dispatcher.start();

        getWorkers();
        getTasks();
    }

    // List the task znodes and (re)install the children watch on /dist27/tasks.
    void getTasks()
    {
        zk.getChildren(TASKS, this, (rc, path, ctx, children) -> {
            if (Code.get(rc) != Code.OK) { System.out.println("DISTAPP : MANAGER : getChildren(tasks) failed : " + Code.get(rc)); return; }
            List<String> sorted = new ArrayList<>(children);
            Collections.sort(sorted); // sequence numbers => oldest task first
            synchronized (lock)
            {
                for (String t : sorted)
                    if (knownTasks.add(t))
                    {
                        pendingTasks.addLast(t);
                        System.out.println("DISTAPP : MANAGER : new task " + t + " queued (pending=" + pendingTasks.size() + ")");
                    }
                // Forget tasks whose znode the client deleted after reading its result.
                knownTasks.retainAll(new HashSet<>(children));
                lock.notifyAll();
            }
        }, null);
    }

    // List the worker znodes and (re)install the children watch on /dist27/workers.
    void getWorkers()
    {
        zk.getChildren(WORKERS, this, (rc, path, ctx, children) -> {
            if (Code.get(rc) != Code.OK) { System.out.println("DISTAPP : MANAGER : getChildren(workers) failed : " + Code.get(rc)); return; }
            List<String> newWorkers = new ArrayList<>();
            synchronized (lock)
            {
                for (String w : children)
                    if (knownWorkers.add(w)) newWorkers.add(w);
                // A worker that disappeared must never be picked again.
                knownWorkers.retainAll(new HashSet<>(children));
                idleWorkers.retainAll(knownWorkers);
            }
            // Start watching each new worker's state. Its first read tells us it is idle.
            for (String w : newWorkers)
            {
                System.out.println("DISTAPP : MANAGER : worker joined : " + w);
                watchWorker(w);
            }
        }, null);
    }

    // Read a worker's znode data and (re)install a data watch on it.
    void watchWorker(String worker)
    {
        zk.getData(WORKERS + "/" + worker, this, (rc, path, ctx, data, stat) -> {
            if (Code.get(rc) != Code.OK) return; // NONODE: the worker went away
            String state = new String(data);
            synchronized (lock)
            {
                if (state.startsWith("task-")) return; // our own assignment echoing back, worker still busy

                String finished = assignment.remove(worker);
                if (finished != null)
                {
                    if (state.equals(PREEMPTED))
                    {
                        // Time slice expired: the worker saved the partial state in the task znode. Put it at the back of the queue
                        // so that other waiting tasks (possibly short ones) get a turn first.
                        pendingTasks.addLast(finished);
                        System.out.println("DISTAPP : MANAGER : " + worker + " preempted " + finished + ", re-queued (pending=" + pendingTasks.size() + ")");
                    }
                    else
                        System.out.println("DISTAPP : MANAGER : " + worker + " completed " + finished);
                }
                if (!idleWorkers.contains(worker) && knownWorkers.contains(worker))
                {
                    idleWorkers.addLast(worker);
                    System.out.println("DISTAPP : MANAGER : worker " + worker + " is idle (idle=" + idleWorkers.size() + ")");
                }
                lock.notifyAll();
            }
        }, null);
    }

    // Dispatcher thread: blocks until there is a pending task AND an idle worker, then assigns. No polling.
    void dispatchLoop()
    {
        while (true)
        {
            String task, worker;
            synchronized (lock)
            {
                while (pendingTasks.isEmpty() || idleWorkers.isEmpty())
                {
                    try { lock.wait(); }
                    catch (InterruptedException ie) { return; }
                }
                task = pendingTasks.pollFirst();
                worker = idleWorkers.pollFirst();
                assignment.put(worker, task);
            }
            System.out.println("DISTAPP : MANAGER : assigning " + task + " to " + worker);
            // Assign by writing the task name into the worker's znode. The worker is watching it.
            final String w = worker, t = task;
            zk.setData(WORKERS + "/" + worker, task.getBytes(), -1, (rc, path, ctx, stat) -> {
                if (Code.get(rc) != Code.OK)
                {
                    // Worker vanished between being picked and being assigned: put the task back.
                    System.out.println("DISTAPP : MANAGER : could not assign " + t + " to " + w + " : " + Code.get(rc));
                    synchronized (lock)
                    {
                        assignment.remove(w);
                        pendingTasks.addFirst(t);
                        lock.notifyAll();
                    }
                }
            }, null);
        }
    }

    // =====================================================================================
    //                                       WORKER
    // =====================================================================================

    void startWorker()
    {
        computeThread = new Thread(this::computeLoop, "compute");
        computeThread.setDaemon(true);
        computeThread.start();

        myWorkerPath = WORKERS + "/" + pinfo;
        zk.create(myWorkerPath, IDLE.getBytes(), Ids.OPEN_ACL_UNSAFE, CreateMode.EPHEMERAL, (rc, path, ctx, name) -> {
            if (Code.get(rc) != Code.OK) { System.out.println("DISTAPP : WORKER : could not register : " + Code.get(rc)); return; }
            System.out.println("DISTAPP : WORKER : registered as " + path);
            watchMyself();
        }, null);
    }

    // Read our own znode and (re)install a data watch on it, so we hear about assignments.
    void watchMyself()
    {
        zk.getData(myWorkerPath, this, (rc, path, ctx, data, stat) -> {
            if (Code.get(rc) != Code.OK) { System.out.println("DISTAPP : WORKER : getData(self) failed : " + Code.get(rc)); return; }
            String state = new String(data);
            if (!state.startsWith("task-")) return;           // "idle"/"preempted": our own write echoing back
            if (state.equals(currentTask)) return;            // already running it
            currentTask = state;
            System.out.println("DISTAPP : WORKER : assigned " + state);
            fetchTask(state);
        }, null);
    }

    // Fetch the (possibly partially computed) task object, then hand it to the compute thread.
    void fetchTask(String taskName)
    {
        zk.getData(TASKS + "/" + taskName, false, (rc, path, ctx, data, stat) -> {
            if (Code.get(rc) != Code.OK) { System.out.println("DISTAPP : WORKER : could not read " + taskName + " : " + Code.get(rc)); return; }
            try
            {
                DistTask dt = (DistTask) new ObjectInputStream(new ByteArrayInputStream(data)).readObject();
                jobs.add(new Job(taskName, dt)); // non-blocking hand-off
            }
            catch (IOException | ClassNotFoundException e) { System.out.println("DISTAPP : WORKER : could not deserialize " + taskName + " : " + e); }
        }, null);
    }

    // Compute thread: runs one task at a time, for at most one time slice.
    void computeLoop()
    {
        while (true)
        {
            final Job job;
            try { job = jobs.take(); }
            catch (InterruptedException ie) { continue; } // stray interrupt; ignore

            System.out.println("DISTAPP : WORKER : starting " + job.taskName + " (time slice " + TIMESLICE_MS + " ms)");
            // The timer only interrupts if THIS job is still computing (never the next one).
            ScheduledFuture<?> timer = sliceTimer.schedule(() -> {
                synchronized (sliceLock) { if (runningJob == job) computeThread.interrupt(); }
            }, TIMESLICE_MS, TimeUnit.MILLISECONDS);

            boolean done;
            try
            {
                synchronized (sliceLock) { runningJob = job; }
                job.task.compute();
                done = true;
            }
            catch (InterruptedException ie) { done = false; }
            finally
            {
                synchronized (sliceLock) { runningJob = null; }
                timer.cancel(false);
                Thread.interrupted(); // clear the flag in case the timer fired just as compute() returned
            }

            byte[] taskSerial;
            try
            {
                ByteArrayOutputStream bos = new ByteArrayOutputStream();
                ObjectOutputStream oos = new ObjectOutputStream(bos);
                oos.writeObject(job.task); oos.flush();
                taskSerial = bos.toByteArray();
            }
            catch (IOException e) { System.out.println("DISTAPP : WORKER : could not serialize " + job.taskName + " : " + e); continue; }

            String taskPath = TASKS + "/" + job.taskName;
            currentTask = null;
            // Requests from one session are applied in order, so the task data / result is always stored
            // before the manager sees that we are free again.
            if (done)
            {
                System.out.println("DISTAPP : WORKER : completed " + job.taskName + ", writing result");
                zk.create(taskPath + "/result", taskSerial, Ids.OPEN_ACL_UNSAFE, CreateMode.PERSISTENT, (rc, p, c, n) -> {
                    if (Code.get(rc) != Code.OK) System.out.println("DISTAPP : WORKER : could not create result : " + Code.get(rc));
                }, null);
                setMyState(IDLE);
            }
            else
            {
                System.out.println("DISTAPP : WORKER : time slice expired for " + job.taskName + ", saving state and releasing it");
                zk.setData(taskPath, taskSerial, -1, (rc, p, c, s) -> {
                    if (Code.get(rc) != Code.OK) System.out.println("DISTAPP : WORKER : could not save state : " + Code.get(rc));
                }, null);
                setMyState(PREEMPTED);
            }
        }
    }

    void setMyState(String state)
    {
        zk.setData(myWorkerPath, state.getBytes(), -1, (rc, p, c, s) -> {
            if (Code.get(rc) != Code.OK) System.out.println("DISTAPP : WORKER : could not set state " + state + " : " + Code.get(rc));
        }, null);
    }

    // =====================================================================================
    //                                       WATCHER
    // =====================================================================================

    public void process(WatchedEvent e)
    {
        // Runs on the ZooKeeper EventThread: never block or compute here, only re-read and hand off.
        System.out.println("DISTAPP : Event received : " + e);

        if (e.getType() == Watcher.Event.EventType.None)
        {
            if (e.getState() == Watcher.Event.KeeperState.SyncConnected && !initialized)
            {
                initialized = true;
                initialize();
            }
            return;
        }

        String path = e.getPath();
        if (isManager)
        {
            if (e.getType() == Watcher.Event.EventType.NodeChildrenChanged && path.equals(TASKS)) getTasks();
            else if (e.getType() == Watcher.Event.EventType.NodeChildrenChanged && path.equals(WORKERS)) getWorkers();
            else if (e.getType() == Watcher.Event.EventType.NodeDataChanged && path.startsWith(WORKERS + "/"))
                watchWorker(path.substring(WORKERS.length() + 1));
        }
        else
        {
            if (e.getType() == Watcher.Event.EventType.NodeDataChanged && path.equals(myWorkerPath)) watchMyself();
        }
    }

    public static void main(String args[]) throws Exception
    {
        if (args.length > 0) TIMESLICE_MS = Long.parseLong(args[0]);

        // Read the ZooKeeper ensemble information from the environment variable.
        DistProcess dt = new DistProcess(System.getenv("ZKSERVER"));

        // On kill (SIGTERM / Ctrl+C) close the session so our ephemeral znodes disappear immediately.
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            try { if (dt.zk != null) dt.zk.close(); } catch (InterruptedException ignored) {}
        }));

        dt.startProcess();

        // Keep the process up forever (until killed). The main thread just sleeps; all work happens in the other threads.
        synchronized (dt) { while (true) dt.wait(); }
    }
}
