import java.util.LinkedList;
import java.util.Random;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

public class ProducerConsumerPoisonPill2 {

    static LinkedList<String> buffer = new LinkedList<>();
    static final int BUFFER_SIZE = 10;
    static final String POISON_PILL = new String("POISON_PILL");

    static final ReentrantLock lock = new ReentrantLock(true);
    static final Condition bufferNotFull = lock.newCondition();
    static final Condition bufferNotEmpty = lock.newCondition();
    static final int producerCount = 2;
    static final AtomicInteger activeProducers = new AtomicInteger(producerCount);

    public static void main(String[] args) {
        class Producer extends Thread {
            private String name;
            private final int noToProduce;

            public Producer(String name, int noToProduce) {
                this.name = name;
                this.noToProduce = noToProduce;
            }
            @Override
            public void run() {
                Random r = new Random();
                String[] words = {"aaa", "bbb", "ccc", "ddd", "eee", "fff"};
                int noAlreadyProduced = 0;
                try {
                    while (noAlreadyProduced < noToProduce) {
                        lock.lock();
                        try {
                            while (buffer.size() == BUFFER_SIZE) {
                                System.out.println("Producer " + name + " is waiting, full buffer");
                                bufferNotFull.await();
                            }

                            String s = words[r.nextInt(words.length)];
                            System.out.println("Producer " + name + " produces: " + s);
                            buffer.addLast(s);
                            noAlreadyProduced++;

                            bufferNotEmpty.signal();
                        } finally {
                            lock.unlock();
                        }
                    }
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        } finally {
                            // Ten producent kończy pracę; pigułkę wysyła dopiero OSTATNI aktywny producent
                            if (activeProducers.decrementAndGet() == 0) {
                                lock.lock();
                                try {
                                    while (buffer.size() == BUFFER_SIZE) {
                                        bufferNotFull.await();
                                    }
                                    System.out.println("Last producer finished -> sending POISON_PILL");
                                    buffer.addLast(POISON_PILL);
                                    bufferNotEmpty.signal();
                                } catch (InterruptedException e) {
                                    Thread.currentThread().interrupt();
                                } finally {
                                    lock.unlock();
                                }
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
                try {
                    while (true) {
                        String elem;
                        lock.lock();
                        try {
                            while (buffer.size() == 0) {
                                System.out.println("Consumer " + name + " is waiting, empty buffer");
                                bufferNotEmpty.await();
                            }

                            elem = buffer.removeFirst();

                            if (elem == POISON_PILL) {
                                // Zostawiamy pigułkę dla kolejnych konsumentów i kończymy pracę
                                buffer.addLast(POISON_PILL);
                                bufferNotEmpty.signal();
                                System.out.println("Consumer " + name + " received POISON_PILL and finishes");
                                break;
                            }

                            bufferNotFull.signal();
                        } finally {
                            lock.unlock();
                        }

                        // Przetwarzanie elementu poza sekcją krytyczną
                        System.out.println("Consumer " + name + " consumes: " + elem
                                + " and processes it to: " + elem.toUpperCase());
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        }


        new Consumer("I").start();
        new Consumer("II").start();
        new Consumer("III").start();

        new Producer("I", 2).start();
        new Producer("II", 2).start();
    }

}
