import java.util.LinkedList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.Random;
public class ProducerConsumerPoisonPill {
    static final String POISON_PILL = "POISON_PILL";
    static final LinkedList<String> buffer = new LinkedList<>();
    static final int BUFFER_SIZE = 3;
    static final ReentrantLock lock = new ReentrantLock(true);
    static final Condition bufferNotFull = lock.newCondition();
    static final Condition bufferNotEmpty = lock.newCondition();
    static final AtomicInteger totalProduced = new AtomicInteger();
    static final AtomicInteger totalConsumed = new AtomicInteger();
    static void put(String s) throws InterruptedException {
        lock.lock();
        try {
            while (buffer.size() == BUFFER_SIZE) {
                bufferNotFull.await();
            }
            buffer.addLast(s);
            bufferNotEmpty.signal();
        } finally {
            lock.unlock();
        }
    }
    static String take() throws InterruptedException {
        lock.lock();
        try {
            while (buffer.size() == 0) {
                bufferNotEmpty.await();
            }
            String elem = buffer.removeFirst();
            bufferNotFull.signal();
            return elem;
        } finally {
            lock.unlock();
        }
    }
    public static void main(String[] args) throws InterruptedException {
        class Producer extends Thread {private final String name;
            public Producer(String name) {
                this.name = name;
            }
            @Override
            public void run() {
                Random r = new Random();
                String[] words = {"aaa", "bbb", "ccc", "ddd", "eee", "fff"};
// producent sam "wie", kiedy skończyły mu się dane
                int toProduce = 1 + r.nextInt(5);
                try {
                    for (int i = 0; i < toProduce; i++) {
                        String s = words[r.nextInt(words.length)];
                        System.out.println("Producer " + name + " produces: " + s);
                        put(s);
                        totalProduced.incrementAndGet();
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                System.out.println("Producer " + name + " has no more data");
            }
        }
        class Consumer extends Thread {
            private final String name;
            public Consumer(String name) {
                this.name = name;
            }
            @Override
            public void run() {
                try {
                    while (true) {
                        String elem = take();
                        if (elem.equals(POISON_PILL)) {
                            System.out.println(
                                    "Consumer " + name + " got poison pill, ends");
                            break;
                        }
                        totalConsumed.incrementAndGet();
                        System.out.println("Consumer " + name + " consumes: " + elem
                                + " and processes it to: " + elem.toUpperCase());
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        }
        Producer[] producers = {new Producer("I"), new Producer("II")};
        Consumer[] consumers = {new Consumer("I"), new Consumer("II")};
        for (Thread t : producers) {
            t.start();
        }
        for (Thread t : consumers) {
            t.start();
        }
// gdy producenci skończą, wysyłamy po jednej "tabletce" na konsumenta
        for (Thread t : producers) {
            t.join();
        }
        for (int i = 0; i < consumers.length; i++) {
            put(POISON_PILL);
        }for (Thread t : consumers) {
            t.join();
        }
        System.out.println("Produced: " + totalProduced.get()
                + ", consumed: " + totalConsumed.get()
                + ", buffer size: " + buffer.size());
    }
}