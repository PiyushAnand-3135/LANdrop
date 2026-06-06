package core

import (
	"net"
	"log"
	"time"
)

func ListenToSender() string{

	// setup the discovery antenna which finds the devices on the network
	addr, err := net.ResolveUDPAddr("udp", ":9999")
	if err != nil{
		log.Fatal("Could not assign port 9999 since its busy", err)
	}

	//turns on the antenna to lookup for devices
	conn, err := net.ListenUDP("udp", addr)
	if err != nil{
		log.Fatal("Could not establish the connection to the PORT", err)
	}

	defer conn.Close()

	log.Printf("Discovery Radar is now active. Looking for senders now.")

	buffer := make([]byte, 1024)
	n, remoteAddr, err := conn.ReadFromUDP(buffer)
	if err != nil{
		log.Println("Failed to extract address of the sender. Now terminating")
		return "";
	}
	
	message := string(buffer[:n])
	if message == "LAN_DROP_PEER_HERE"{
		log.Printf("🎯 FOUND PEER! Connected to sender at network location: %s\n", remoteAddr.IP.String())
		return remoteAddr.IP.String()
	}

	return ""
}

// BroadcastPresence blasts a UDP beacon packet across the entire Wi-Fi subnet every 1 second
func BroadcastPresence(stopChan chan bool) {
	// 1. Configure the universal broadcast address layout on port 9999
	addr, err := net.ResolveUDPAddr("udp", "255.255.255.255:9999")
	if err != nil {
		log.Fatal("Failed to configure broadcast address:", err)
	}

	// 2. Open an outbound UDP socket channel
	conn, err := net.DialUDP("udp", nil, addr)
	if err != nil {
		log.Fatal("Failed to open UDP outbound broadcast channel:", err)
	}
	defer conn.Close()

	log.Println("Auto-Discovery: Blasting network beacon waves. Waiting for peer lookup...")

	// 3. Heartbeat loop: Shout our password until main.go tells us to stop
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			// Every 1 second, pack the secret passphrase and blast it into the airwaves
			_, err := conn.Write([]byte("LAN_DROP_PEER_HERE"))
			if err != nil {
				log.Println("Failed to broadcast presence beacon:", err)
			}
		case <-stopChan:
			// If main.go closes this channel, instantly turn off the megaphone
			log.Println("Discovery beacon turned off. Handshake finalized.")
			return
		}
	}
}
