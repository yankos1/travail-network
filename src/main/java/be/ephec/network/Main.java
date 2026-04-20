package be.ephec.network;

import be.ephec.network.protocol.Paquet;

//TIP To <b>Run</b> code, press <shortcut actionId="Run"/> or
// click the <icon src="AllIcons.Actions.Execute"/> icon in the gutter.
public class Main {
    static void main() {
        Paquet p1 = new Paquet(1, true, false, false, false, "hello".getBytes());

        byte[] bytes = p1.toBytes();
        Paquet p2 = Paquet.fromBytes(bytes);

        System.out.println(p2);
    }
}
