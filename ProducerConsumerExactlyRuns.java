import java.util.LinkedList;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.Random;
public class ProducerConsumerExactlyRuns {
    static final LinkedList<String> buffer = new LinkedList<>();
    static final int BUFFER_10 = 10;
    static final ReentrantLock lock = new ReentrantLock(true);
    static final Condition bufferNotFull = lock.newCondition();
    static final Condition bufferNotEmpty = lock.newCondition();
    public static void main(String[] args) throws InterruptedException {
        class Producer extends Thread {
            private final String name;
            private final int toProduce;
            public Producer(String name, int toProduce) {
                this.name = name;
                this.toProduce = toProduce;
            }
            @Override
            public void run() {
                Random r = new Random();
                String[] words = {"aaa", "bbb", "ccc", "ddd", "eee", "fff"};
                int produced = 0;
                while (produced < toProduce) {
                    lock.lock();
                    try {
                        while (buffer.size() == BUFFER_10) {
                            System.out.println(
                                    "Producer " + name + " is waiting, full buffer");
                            bufferNotFull.await();
                        }
                        String s = words[r.nextInt(words.length)];
                        System.out.println("Producer " + name + " produces: " + s);
                        buffer.addLast(s);
                        produced++;
                        bufferNotEmpty.signal();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        break;
                    } finally {
                        lock.unlock();
                    }
                }
                System.out.println("Producer " + name + " finished, produced "
                        + produced + " element(s)");
            }
        }
        class Consumer extends Thread {private final String name;
            private final int toConsume;
            public Consumer(String name, int toConsume) {
                this.name = name;
                this.toConsume = toConsume;
            }
            @Override
            public void run() {
                int consumed = 0;
                while (consumed < toConsume) {
                    lock.lock();
                    try {
                        while (buffer.size() == 0) {
                            System.out.println(
                                    "Consumer " + name + " is waiting, empty buffer");
                            bufferNotEmpty.await();
                        }
                        String elem = buffer.getFirst();
                        System.out.println("Consumer " + name + " consumes: " + elem
                                + " and processes it to: " + elem.toUpperCase());
                        buffer.removeFirst();
                        consumed++;
                        bufferNotFull.signal();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        break;
                    } finally {
                        lock.unlock();
                    }
                }
                System.out.println("Consumer " + name + " finished, consumed "
                        + consumed + " element(s)");
            }
        }
        Thread[] threads = {
                new Producer("I", 1), new Producer("II", 3),
                new Consumer("I", 2), new Consumer("II", 2)
        };
        for (Thread t : threads) {
            t.start();
        }
        for (Thread t : threads) {
            t.join();
        }
        System.out.println("All threads finished, buffer size: " + buffer.size());
    }
}