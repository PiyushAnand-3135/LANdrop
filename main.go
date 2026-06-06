package main

import (
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"time"

	"landrop/core"
)

func main() {
	mode := flag.String("mode", "", "Specify 'send' or 'receive'")
	filePath := flag.String("file", "", "Please enter the location of file to send")
	flag.Parse()

	if *mode == "send" {
		if *filePath == "" {
			fmt.Println("Error: Please specify a file path using -file=[path]")
			os.Exit(1)
		}
		log.Printf("🏎️  Initializing LanDrop Sender for: %s\n", *filePath)

		stopChan := make(chan bool)
		go core.BroadcastPresence(stopChan)

		log.Println("📡 Blasting beacons. Waiting for receiver laptop to respond automatically...")
		listener, err := net.Listen("tcp", ":8080")
		if err != nil {
			log.Fatal("Failed to open handshake listener port:", err)
		}

		conn, err := listener.Accept()
		if err != nil {
			log.Fatal("Handshake connection broken:", err)
		}

		receiverIP, _, _ := net.SplitHostPort(conn.RemoteAddr().String())
		conn.Close()
		listener.Close() 
		stopChan <- true 

		log.Printf("🎯 TARGET MATCHED! Found receiver at: %s\n", receiverIP)

		numStreams := 4
		core.StartSender(receiverIP, *filePath, numStreams)

	} else if *mode == "receive" {
		log.Println("📥 Initializing LanDrop Receiver.")

		senderIP := core.ListenToSender()
		if senderIP == "" {
			log.Fatal("❌ Discovery failed: Peer handshake dropped.")
		}

		time.Sleep(500 * time.Millisecond)

		log.Println("🔗 Handshaking back to sender to register location...")
		backConn, err := net.Dial("tcp", senderIP+":8080")
		if err != nil {
			log.Fatal("Failed to reply back to sender:", err)
		}
		backConn.Close()

		numStreams := 4
		log.Printf("🚀 Handshake complete! Opening dynamic receiver engines...")
		
		// Scaled dynamically! No hardcoded size argument needed anymore.
		core.StartReceiver(numStreams) 

	} else {
		fmt.Println("Usage: \n  ./landrop -mode send -file 'game.zip'\n  ./landrop -mode receive")
	}
}