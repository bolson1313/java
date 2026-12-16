import java.util.LinkedList;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.Random;
public class ProducerConsumerLock {
    static final LinkedList<String> buffer = new LinkedList<>();
    static final int BUFFER_SIZE = 10;
    static final ReentrantLock lock = new ReentrantLock(true);
    static final Condition bufferNotFull = lock.newCondition();
    static final Condition bufferNotEmpty = lock.newCondition();
    public static void main(String[] args) {
        class Producer extends Thread {
            private final String name;
            public Producer(String name) {
                this.name = name;
            }
            @Override
            public void run() {
                Random r = new Random();
                String[] words = {"aaa", "bbb", "ccc", "ddd", "eee", "fff"};
                while (true) {
                    lock.lock();
                    try {
                        while (buffer.size() == BUFFER_SIZE) {
                            System.out.println("Producer " + name + " is waiting, full buffer");
                            bufferNotFull.await();
                        }
                        String s = words[r.nextInt(words.length)];
                        System.out.println("Producer " + name + " produces: " + s);
                        buffer.addLast(s);bufferNotEmpty.signal();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        break;
                    } finally {
                        lock.unlock();
                    }
                }
            }
        }
        class Consumer extends Thread {
            private final String name;
            public Consumer(String name) {
                this.name = name;
            }
            @Override
            public void run() {
                while (true) {
                    lock.lock();
                    try {
                        while (buffer.size() == 0) {
                            System.out.println("Consumer " + name + " is waiting, empty buffer");
                            bufferNotEmpty.await();
                        }
                        String elem = buffer.getFirst();
                        System.out.println("Consumer " + name + " consumes: " + elem + " and processes it to: "
                                + elem.toUpperCase());
                        buffer.removeFirst();
                        bufferNotFull.signal();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        break;
                    } finally {
                        lock.unlock();
                    }
                }
            }
        }
        new Producer("I").start();
        new Producer("II").start();
        new Producer("III").start();
        new Consumer("I").start();
        new Consumer("II").start();
    }
}