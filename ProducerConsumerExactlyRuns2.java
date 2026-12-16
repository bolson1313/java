import java.util.LinkedList;
import java.util.Random;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

public class ProducerConsumerExactlyRuns2 {
    static LinkedList<String> buffer = new LinkedList<>();
    static final int BUFFER_SIZE = 20;
    static ReentrantLock lock = new ReentrantLock(true);
    static Condition bufferNotFull = lock.newCondition();
    static Condition bufferNotEmpty = lock.newCondition();

    public static void main(String[] args) {

        class Producer extends Thread {
            private final String name;
            private final int noToProduce;
            public Producer(String name, int noToProduce) {
                this.name = name;
                this.noToProduce = noToProduce;
            }
            @Override
            public void run() {
                Random r = new Random();
                String[] words = {"aaa", "bbb", "ccc", "ddd", "eee", "fff"};
                int itemProduced = 0;
                while (itemProduced < noToProduce) {
                    lock.lock();
                    try {
                        while (buffer.size() == BUFFER_SIZE) {
                            System.out.println("Producer " + name + " is waiting, full buffer");
                            bufferNotFull.await();
                        }

                        String s = words[r.nextInt(words.length)];
                        System.out.println("Producer " + name + " produces: " + s);
                        buffer.addLast(s);
                        itemProduced++;

                        bufferNotEmpty.signal();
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
            private final int noToConsume;
            public Consumer(String name, int noToConsume) {
                this.name = name;
                this.noToConsume = noToConsume;
            }
            @Override
            public void run() {
                int itemConsumed = 0;
                while (itemConsumed < noToConsume) {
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
                        itemConsumed++;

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

        new Producer("I", 1).start();
        new Producer("II", 3).start();

        new Consumer("I", 2).start();
        new Consumer("II", 2).start();
    }
}
