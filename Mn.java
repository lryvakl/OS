import java.io.*;
import java.util.Scanner;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;

public class Mn {
    private static final ExecutorService exec = Executors.newCachedThreadPool();

    static class FnComponent implements Runnable {
        private final PipedInputStream inFromMn;
        private final PipedOutputStream outToMn;
        private final String name;

        public FnComponent(String name, PipedInputStream inFromMn, PipedOutputStream outToMn) {
            this.name = name;
            this.inFromMn = inFromMn;
            this.outToMn = outToMn;
        }

        @Override
        public void run() {
            try (BufferedReader reader = new BufferedReader(new InputStreamReader(inFromMn));
                 BufferedWriter writer = new BufferedWriter(new OutputStreamWriter(outToMn))) {

                String line = reader.readLine();
                if (line == null) return;

                int x = Integer.parseInt(line.trim());

                long sleepTime = name.equals("fn1") ? 3000 : 1000;
                try {
                    Thread.sleep(sleepTime);
                } catch (InterruptedException e) {
                    return;
                }

                int result;
                if (name.equals("fn1")) {
                    result = x * 2;
                } else {
                    result = x + 3;
                }

                writer.write(Integer.toString(result));
                writer.newLine();
                writer.flush();

            } catch (Exception e) {
              //ignored
            }
        }
    }

    public static void main(String[] args) throws IOException {
        System.out.println("--- System Started ---");
        System.out.println("Commands: Enter an integer to calculate, or 'exit' to quit.");
        Scanner console = new Scanner(System.in);

        while (true) {
            System.out.print("\n[Mn] Enter x : ");
            if (!console.hasNextLine()) break;
            String input = console.nextLine().trim();

            if ("exit".equalsIgnoreCase(input)) break;
            if (input.isEmpty()) continue;

            int x;
            try {
                x = Integer.parseInt(input);
            } catch (NumberFormatException e) {
                System.out.println("[Mn] Invalid number.");
                continue;
            }

            performCalculation(x);
        }

        exec.shutdownNow();
    }

    private static void performCalculation(int x) throws IOException {
        System.out.println("[Mn] Starting computation threads for x=" + x + "...");
        System.out.println("[Mn] [INFO] Press 'q' + Enter to CANCEL calculation.");

        PipedOutputStream toFn1 = new PipedOutputStream();
        PipedInputStream inFn1 = new PipedInputStream(toFn1);
        PipedOutputStream outFn1 = new PipedOutputStream();
        PipedInputStream fromFn1 = new PipedInputStream(outFn1);

        PipedOutputStream toFn2 = new PipedOutputStream();
        PipedInputStream inFn2 = new PipedInputStream(toFn2);
        PipedOutputStream outFn2 = new PipedOutputStream();
        PipedInputStream fromFn2 = new PipedInputStream(outFn2);

        FnComponent fn1 = new FnComponent("fn1", inFn1, outFn1);
        FnComponent fn2 = new FnComponent("fn2", inFn2, outFn2);

        Thread t1 = new Thread(fn1);
        Thread t2 = new Thread(fn2);
        t1.setDaemon(true);
        t2.setDaemon(true);
        t1.start();
        t2.start();

        writeInputAsync(toFn1, x);
        writeInputAsync(toFn2, x);

        CompletableFuture<Integer> f1 = readResultAsync(fromFn1, "fn1")
                .orTimeout(10, TimeUnit.SECONDS);
        CompletableFuture<Integer> f2 = readResultAsync(fromFn2, "fn2")
                .orTimeout(10, TimeUnit.SECONDS);
        CompletableFuture<Void> allDone = CompletableFuture.allOf(f1, f2);

        AtomicBoolean cancelled = new AtomicBoolean(false);

        Future<?> monitor = exec.submit(() -> {
            try {
                while (!allDone.isDone() && !cancelled.get()) {
                    if (System.in.available() > 0) {
                        int key = System.in.read();
                        if (key == 'q' || key == 'Q') {
                            cancelled.set(true);
                            while (System.in.available() > 0) System.in.read();
                            break;
                        }
                    }
                    Thread.sleep(100);
                }
            } catch (Exception e) {}
        });

        try {
            while (!allDone.isDone()) {
                if (cancelled.get()) {
                    System.out.println("\n[Mn] !!! CANCELLATION REQUESTED !!!");

                    t1.interrupt();
                    t2.interrupt();
                    f1.cancel(true);
                    f2.cancel(true);

                    toFn1.close(); outFn1.close();
                    toFn2.close(); outFn2.close();

                    Thread.sleep(1000);
                    System.out.println("[Mn] Calculation cancelled by user. Reason: Manual interruption.");

                    int status = 0;
                    if (f1.isDone() && !f1.isCancelled() && !f1.isCompletedExceptionally()) status |= 1;
                    if (f2.isDone() && !f2.isCancelled() && !f2.isCompletedExceptionally()) status |= 2;
                    System.out.println("[Mn] Completion Status Bitmap: " + Integer.toBinaryString(status));

                    return;
                }
                Thread.sleep(100);
            }

            int res1 = f1.get();
            int res2 = f2.get();
            System.out.println("\n[Mn] fn1 result: " + res1);
            System.out.println("[Mn] fn2 result: " + res2);

            // Конкатенація
            String result = String.valueOf(res1) + String.valueOf(res2);
            System.out.println("--- Final Result (Concatenation): " + result + " ---");
            System.out.println("--- Status: Success (11) ---");

        } catch (Exception e) {
            System.out.println("[Mn] Error/Interruption.");
        } finally {
            monitor.cancel(true);
            try { toFn1.close(); fromFn1.close(); } catch (IOException e) {}
            try { toFn2.close(); fromFn2.close(); } catch (IOException e) {}
        }
    }

    private static void writeInputAsync(PipedOutputStream out, int x) {
        exec.submit(() -> {
            try (BufferedWriter writer = new BufferedWriter(new OutputStreamWriter(out))) {
                writer.write(Integer.toString(x));
                writer.newLine();
                writer.flush();
            } catch (IOException e) {}
        });
    }

    private static CompletableFuture<Integer> readResultAsync(PipedInputStream in, String name) {
        return CompletableFuture.supplyAsync(() -> {
            try (BufferedReader reader = new BufferedReader(new InputStreamReader(in))) {
                String line = reader.readLine();
                if (line == null) throw new IOException("Closed");
                return Integer.parseInt(line.trim());
            } catch (Exception e) {
                throw new CompletionException(e);
            }
        }, exec);
    }
}