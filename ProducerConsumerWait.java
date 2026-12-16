import java.util.LinkedList;
import java.util.Random;
public class ProducerConsumerWait {
    static LinkedList<String> buffer = new LinkedList<>();
    static final int BUFFER_SIZE = 10;
    public static void main(String[] args) {
        class Producer extends Thread {
            private String name;
            public Producer(String name) {
                this.name = name;
            }
            @Override
            public void run() {
                while (true) {
                    synchronized (buffer) {
                        while (buffer.size() == BUFFER_SIZE) {
                            try {
                                System.out.println("Producer " + name + " is waiting, full buffer");
                                buffer.wait();
                            } catch (InterruptedException e) {
                                e.printStackTrace();
                            }
                        }
                        Random r = new Random();
                        String[] words = {"aaa", "bbb", "ccc", "ddd", "eee", "fff"};
                        String s = words[r.nextInt(words.length)];
                        System.out.println("Producer " + name + " produces: " + s);
                        System.out.println("Producer Buffer size: " + buffer.size());
                        buffer.addLast(s);
                        buffer.notifyAll();
                    }
                }
            }
        }
        class Consumer extends Thread {
            private String name;
            public Consumer(String name) {
                this.name = name;
            }
            @Override
            public void run() {
                while (true) {
                    synchronized (buffer) {
                        while (buffer.size() == 0) {
                            try {
                                System.out.println("Consumer " + name + " is waiting, empty buffer");
                                buffer.wait();
                            } catch (InterruptedException e) {
                                e.printStackTrace();
                            }
                        }
                        String elem = buffer.getFirst();
                        System.out.println("Consumer Buffer size: " + buffer.size());
                        System.out.println("Consumer" + name + " consumes: " + elem + " and process it to: " +
                                elem.toUpperCase());
                        buffer.removeFirst();
                        buffer.notifyAll();
                    }
                }
            }
        }
        new Consumer("I").start();new Consumer("II").start();
        new Producer("I").start();
        new Producer("II").start();
        new Producer("III").start();
        new Producer("IV").start();
    }
}