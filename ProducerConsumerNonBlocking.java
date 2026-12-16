import java.util.*;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
public class ProducerConsumerNonBlocking {
    static LinkedList<String> buffer = new LinkedList<>();
    static final int BUFFER_SIZE = 10;
    static final int LOCAL_LIMIT = 10;
    static ReentrantLock lock = new ReentrantLock(true);
    static Condition bufferNotEmpty = lock.newCondition();
    public static void main(String[] args) {
        class Producer extends Thread {
            private String name;
            private ArrayList<String> localItems;
            private final String[] words = {"aaa", "bbb", "ccc", "ddd", "eee", "fff"};
            private final Random r = new Random();
            public Producer(String name) {
                this.name = name;
                this.localItems = new ArrayList<>();
            }
            void produceElem() {
                String word = words[r.nextInt(words.length)];
                localItems.add(word);
                System.out.println("Producer " + name + " produced " + word);
            }
            void produce() {
                if (localItems.size() < LOCAL_LIMIT) {
                    produceElem();
                }
            }
            @Override
            public void run() {
                while (true) {
                    produce();
                    if (!localItems.isEmpty() && lock.tryLock()) {
                        int howMany = 0;
                        try {
                            int availableSpace = BUFFER_SIZE - buffer.size();
                            if (availableSpace > 0) {
                                howMany = Math.min(localItems.size(), availableSpace);
                                List<String> batch = localItems.subList(0, howMany);
                                buffer.addAll(batch);
                                batch.clear();
                                bufferNotEmpty.signal();}
                        } finally {
                            lock.unlock();
                        }
                        if (howMany > 0) {
                            System.out.println("Producer " + name + " moved " + howMany
                                    + " items; global buffer size: " + buffer.size());
                        }
                    } else if (localItems.size() >= LOCAL_LIMIT) {
                        Thread.onSpinWait();
                    }
                }
            }
        }
        class Consumer extends Thread {
            private final String name;
            private final ArrayList<String> localItems = new ArrayList<>();
            public Consumer(String name) {
                super("Consumer " + name);
                this.name = name;
            }// przetwarzanie lokalnego elementu - bez zajmowania bufora
            void consumeElem() {
                String elem = localItems.remove(0);
                System.out.println("Consumer " + name + " consumes: " + elem
                        + " and processes it to: " + elem.toUpperCase());
            }
            void consume() {
                if (!localItems.isEmpty()) {
                    consumeElem();
                }
            }
            @Override
            public void run() {
                while (true) {
                    consume();
                    if (localItems.size() < LOCAL_LIMIT && lock.tryLock()) {
                        int howMany = 0;
                        int globalSize = 0;
                        try {
                            howMany = Math.min(buffer.size(),
                                    LOCAL_LIMIT - localItems.size());
                            for (int i = 0; i < howMany; i++) {
                                localItems.add(buffer.removeFirst());
                            }
                            globalSize = buffer.size();
                        } finally {
                            lock.unlock();
                        }
                        if (howMany > 0) {
                            System.out.println("Consumer " + name + " took "
                                    + howMany + " items; global buffer size: "
                                    + globalSize);
                        }
                    }
                    if (localItems.isEmpty()) {
                        Thread.onSpinWait();
                    }
                }
            }
        }
        new Producer("I").start();
        new Producer("II").start();
        new Consumer("I").start();
        new Consumer("II").start();
        new Consumer("III").start();
        new Consumer("IV").start();
    }
}