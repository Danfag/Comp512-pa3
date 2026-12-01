/*
Copyright
All materials provided to the students as part of this course is the property of respective authors. Publishing them to third-party (including websites) is prohibited. Students may save it for their personal use, indefinitely, including personal cloud storage spaces. Further, no assessments published as part of this course may be shared with anyone else. Violators of this copyright infringement may face legal actions in addition to the University disciplinary proceedings.
©2022, Joseph D’Silva; ©2024/2026, Bettina Kemme; ©2025, Olivier Michaud
*/
import java.io.*;

import java.lang.classfile.attribute.CodeAttribute;
import java.lang.invoke.StringConcatException;
import java.util.*;

// To get the name of the host.
import java.net.*;

//To get the process id.
import java.lang.management.*;
import java.util.concurrent.*;

import org.apache.zookeeper.*;
import org.apache.zookeeper.ZooDefs.Ids;
import org.apache.zookeeper.KeeperException.*;

import javax.naming.directory.InvalidSearchControlsException;

// TODO
// Replace XX with your group number.
// You may have to add other interfaces such as for threading, etc., as needed.
// This class will contain the logic for both your manager process as well as the worker processes.
//  Make sure that the callbacks and watch do not conflict between your manager's logic and worker's logic.
//		This is important as both the manager and worker may need same kind of callbacks and could result
//			with the same callback functions.
//	For simplicity, so far all the code in a single class (including the callbacks).
//		You are free to break it apart into multiple classes, if that is your programming style or helps
//		you manage the code more modularly.
//	REMEMBER !! Managers and Workers are also clients of ZK and the ZK client library is single thread - Watches & CallBacks should not be used for time consuming tasks.
//		In particular, if the process is a worker, Watches & CallBacks should only be used to assign the "work" to a separate thread inside your program.
public class DistProcess implements Watcher, AsyncCallback.ChildrenCallback, AsyncCallback.StatCallback
{
    ZooKeeper zk;
    String zkServer, pinfo;
    boolean isManager=false;
    boolean initialized=false;
    ThreadPoolExecutor taskPool;
    ScheduledExecutorService scheduler;
    Queue<String> tasks;
    ArrayList<String> workers;
    HashMap<String,Boolean> idle;
    long timeslice;

    DistProcess(String zkhost)
    {
        zkServer=zkhost;
        pinfo = ManagementFactory.getRuntimeMXBean().getName();
        System.out.println("DISTAPP : ZK Connection information : " + zkServer);
        System.out.println("DISTAPP : Process information : " + pinfo);
    }

    void startProcess() throws IOException, UnknownHostException, KeeperException, InterruptedException
    {
        zk = new ZooKeeper(zkServer, 10000, this); //connect to ZK.
    }

    void initialize ()
    {
        try
        {
            runForManager();
            taskPool.submit(() -> manage());
            // See if you can become the manager (i.e, no other manager exists)

                                    // TODO monitor for worker tasks?
        }catch(NodeExistsException nee)
        { isManager=false; } // TODO: What else will you need if this was a worker process?
        catch(UnknownHostException uhe)
        { System.out.println(uhe); }
        catch(KeeperException ke)
        { System.out.println(ke); }
        catch(InterruptedException ie)
        { System.out.println(ie); }

        System.out.println("DISTAPP : Role : " + " I will be functioning as " +(isManager?"manager":"worker"));

    }

    // Manager fetching task znodes...

    void manage() throws InterruptedException {

        while(true){
            while(!isManager){
                wait();
            }
            synchronized (tasks) {

                synchronized (idle) {

                    Iterator<String> cur = workers.iterator();
                    if (tasks.isEmpty()) {
                        continue;
                    }
                    while (!tasks.isEmpty() && cur.hasNext()) {
                        String worker = cur.next();
                        if (!idle.get(worker)) {
                            if (!cur.hasNext()) {
                                continue;
                            }
                            worker = cur.next();
                        }
                        idle.put(worker, false);
                        zk.create("dist27/workers/" + worker + "/task", tasks.poll().getBytes(), Ids.OPEN_ACL_UNSAFE, CREATEMODE.PERSISTENT);
                    }
                }
            }


        }

    }

    void getTasks()
    {
        zk.getChildren("/dist27/tasks", this, this, null);  
    }

    void getWorkers(){
        zk.getChildren("/dist27/workers", this, this, null);

    }

    // Try to become the manager.
    void runForManager() throws UnknownHostException, KeeperException, InterruptedException
    {
        //Try to create an ephemeral node to be the manager, put the hostname and pid of this process as the data.
        // This is an example of Synchronous API invocation as the function waits for the execution and no callback is involved..
        try {
            zk.create("/dist27/manager", pinfo.getBytes(), Ids.OPEN_ACL_UNSAFE, CreateMode.EPHEMERAL);
            isManager=true;
            notify();
            getWorkers();


        }catch(NodeExistsException e){
            zk.create("/dist27/workers/"+pinfo,pinfo.getBytes(), Ids.OPEN_ACL_UNSAFE,CreateMode.PERSISTENT);
            startWorking();

        }

    }

    public void process(WatchedEvent e)
    {
        //Get watcher notifications.

        //!! IMPORTANT !!
        // Do not perform any time consuming/waiting steps here
        //	including in other functions called from here.
        // 	Your will be essentially holding up ZK client library 
        //	thread and you will not get other notifications.
        //	Instead include another thread in your program logic that
        //   does the time consuming "work" and notify that thread from here.

        System.out.println("DISTAPP : Event received : " + e);

        if(e.getType() == Watcher.Event.EventType.None) // This seems to be the event type associated with connections.
        {
            // Once we are connected, do our intialization stuff.
            if(e.getPath() == null && e.getState() ==  Watcher.Event.KeeperState.SyncConnected && initialized == false) 
            {
                initialize();
                initialized = true;
            }
        }

        // Manager should be notified if any new znodes are added to tasks.
        if(e.getType() == Watcher.Event.EventType.NodeChildrenChanged && e.getPath().equals("/dist27/tasks"))
        {
            // There has been changes to the children of the node.
            // We are going to re-install the Watch as well as request for the list of the children.
            getTasks();
        }
        if(e.getType() == Watcher.Event.EventType.NodeChildrenChanged && e.getPath().equals("/dist27/workers"))
        {
            getWorkers();
        }

        if(e.getType() == Watcher.Event.EventType.NodeCreated && e.getPath().equals("dist27/workers/"+pinfo+"/task"))
        {
            System.out.println("DISTAPP : Node created : " + e.getPath());
            //Ask for data in the result znode (asynchronously). We do not have to watch this znode anymore.
            zk.getData("dist27/workers/"+pinfo+"/task", null, this, null);
        }
        if(e.getType()== Watcher.Event.EventType.NodeDeleted && e.getPath().contains("dist27/workers/") && e.getPath().contains("/task"){
            if(!isManager) return;
            String[] path = e.getPath().split('/');
            String worker = path[2];
            idle.put(worker,true);
    }
    }

    private void startWorking(){
        zk.exists("/dist27/workers/"+pinfo+"/task",this,this,null);
    }

    private void executeTask(DistTask dt, String path){

        System.out.println(path);
        try
        {
            //TODO There is quite a bit of worker specific activities here,
            // that should be moved done by a process function as the worker.

            //TODO!! This is not a good approach, you should get the data using an async version of the API.
            //byte[] taskSerial = zk.getData("/dist27/tasks/"+c, false, null);

            // Re-construct our task object.


            //Execute the task.
            //TODO: Again, time consuming stuff. Should be done by some other thread and not inside a callback!
            dt.compute();

            // Serialize our Task object back to a byte array!
            ByteArrayOutputStream bos = new ByteArrayOutputStream();
            ObjectOutputStream oos = new ObjectOutputStream(bos);
            oos.writeObject(dt); oos.flush();
            taskSerial = bos.toByteArray();

            // Store it inside the result node.

            zk.create(path+"/result", taskSerial, Ids.OPEN_ACL_UNSAFE, CreateMode.PERSISTENT);
            //zk.create("/dist27/tasks/"+c+"/result", ("Hello from "+pinfo).getBytes(), Ids.OPEN_ACL_UNSAFE, CreateMode.PERSISTENT);
        }
        catch(NodeExistsException nee){System.out.println(nee);}
        catch(KeeperException ke){System.out.println(ke);}
        catch(InterruptedException ie){System.out.println(ie);
            ByteArrayOutputStream bos = new ByteArrayOutputStream();
            ObjectOutputStream oos = new ObjectOutputStream(bos);
            oos.writeObject(dt); oos.flush();
            taskSerial = bos.toByteArray();

            // Store it inside the result node.

            zk.setData(path, taskSerial, Ids.OPEN_ACL_UNSAFE, CreateMode.PERSISTENT);
        }
        catch(IOException io){System.out.println(io);}
        catch(ClassNotFoundException cne){System.out.println(cne);}
    }

    // Implementing the AsyncCallback.StatCallback interface. This will be invoked by the zk.exists
    public void processResult(int rc, String path, Object ctx, Stat stat)
        {

            // The client is notified that the result is ready; if it is we ask for the Data

            System.out.println("DISTAPP : processResult : StatCallback : " + rc + ":" + path + ":" + ctx + ":" + stat);
            switch(Code.get(rc))
            {
                case OK:
                    //The result znode is ready.
                    System.out.println("DISTAPP : processResult : StatCallback : OK");
                    //Ask for data in the result znode (asynchronously). We do not have to watch this znode anymore.
                    zk.getData("dist27/workers/"+pinfo+"/task", null, this, null);
                    break;

                case NONODE:
                    //The result znode was not ready, we will just make sure to reinstall the watcher.
                    // Ideally we should come here only once!, if at all. That will be the time we called
                    //  exists on the result znode immediately after creating the task znode.
                    System.out.println("DISTAPP : processResult : StatCallback : " + Code.get(rc));
                    zk.exists("/dist27/workers/"+pinfo+"/task",this,null,null);
                    break;

                default:
                    System.out.println("DISTAPP : processResult : StatCallback : " + Code.get(rc));
                    break;
            }

    }
    // Implementing the AsyncCallback.DataCallback. This will be invoked as a result of zk.getData on the result node.
    public void processResult(int rc, String path, Object ctx, byte[] data, Stat stat) throws IOException, ClassNotFoundException {
        if(path.contains("/dist27/workers/")){
            ByteArrayInputStream bis = new ByteArrayInputStream(taskSerial);
            ObjectInput in = new ObjectInputStream(bis);
            String task = (String) in.readObject();
            zk.getData("/dist27/tasks/"+task, null,this, null);
            //zk.delete(path,-1);

        }
        if(path.contains("/dist27/tasks")){
            ByteArrayInputStream bis = new ByteArrayInputStream(data);
            ObjectInput in = new ObjectInputStream(bis);
            DistTask dt = (DistTask) in.readObject();
               Future timedTask = taskPool.submit(()-> executeTask(dt,path));
               scheduler.schedule(
                       () -> timedTask.cancel(true),
                       timeslice,
                       TimeUnit.MILLISECONDS
               );
            zk.delete("dist27/workers/"+pinfo+"/task",-1);

        }

    }



        //Asynchronous callback that is invoked by the zk.getChildren request.
    public void processResult(int rc, String path, Object ctx, List<String> children)
    {

        if (path.contains("/dist27/workers")){
            for(String c : children){
                synchronized (idle) {
                    zk.addWatch("dist27/workers/" + c, this, ADDWATCHMODE.PERSISTENT);
                    idle.put(c, true);
                    workers.add(c);
                }
            }
            return;
        }
        //!! IMPORTANT !!
        // Do not perform any time consuming/waiting steps here
        //	including in other functions called from here.
        // 	Your will be essentially holding up ZK client library
        // This logic is for manager !!
        //Every time a new task znode is created by the client, this will be invoked.

        // TODO: Filter out and go over only the newly created task znodes.
        //		Also have a mechanism to assign these tasks to a "Worker" process.
        //		The worker must invoke the "compute" function of the Task send by the client.
        //What to do if you do not have a free worker process?
        System.out.println("DISTAPP : processResult : " + rc + ":" + path + ":" + ctx);

        for(String c: children)
        {

            synchronized (tasks) {
                tasks.add(c);

            }

        }
    }

    public static void main(String args[]) throws Exception
    {
        //Create a new process
        //Read the ZooKeeper ensemble information from the environment variable.
        DistProcess dt = new DistProcess(System.getenv("ZKSERVER"));
        dt.startProcess();

        //Replace this with an approach that will make sure that the process is up and running forever.
        Thread.sleep(20000); 
    }
}
