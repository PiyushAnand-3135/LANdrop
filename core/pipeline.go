package core

import (
	"encoding/binary"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"sync"
	"time"
)

// Global progress tracker wrapper
type ProgressCounter struct {
	Total      int64
	Current    int64
	Mutex      sync.Mutex
	StartTime  time.Time
}

func (pc *ProgressCounter) Add(n int64) {
	pc.Mutex.Lock()
	defer pc.Mutex.Unlock()

	pc.Current += n
	percent := float64(pc.Current) / float64(pc.Total) * 100

	elapsedDuration := time.Since(pc.StartTime)
	elapsedSeconds := elapsedDuration.Seconds()
	
	// Format time into a clean MM:SS string
	timeString := fmt.Sprintf("%02d:%02d", int(elapsedSeconds)/60, int(elapsedSeconds)%60)

	speed := 0.0
	if elapsedSeconds > 0 {
		speed = (float64(pc.Current) / (1024 * 1024)) / elapsedSeconds
	}

	// Render a 30-character progress bar
	barLength := 30
	completedLength := int(percent / 100 * float64(barLength))

	bar := ""
	for i := 0; i < barLength; i++ {
		if i < completedLength {
			bar += "█"
		} else {
			bar += "░"
		}
	}

	// Added Time Elapsed [%s] right after the MB ticker
	fmt.Printf("\rStreaming: [%s] %.1f%% | %.2f MB/s | (%d/%d MB) | Time: %s", 
		bar, percent, speed, pc.Current/(1024*1024), pc.Total/(1024*1024), timeString)
	
	if pc.Current >= pc.Total {
		fmt.Println() // Move to next line when done
	}
}

// StartReceiver listens for the file size handshake and streams chunks dynamically
func StartReceiver(numStreams int) {
	listener, err := net.Listen("tcp", ":8080")
	if err != nil {
		log.Fatal("Failed to allot port 8080 for receiving", err)
	}
	defer listener.Close()

	metaConn, err := listener.Accept()
	if err != nil {
		log.Fatal("Failed to accept metadata connection:", err)
	}
	
	sizeBuffer := make([]byte, 8)
	_, err = io.ReadFull(metaConn, sizeBuffer)
	if err != nil {
		log.Fatal("Failed to read file size metadata:", err)
	}
	
	totalSize := int64(binary.BigEndian.Uint64(sizeBuffer))
	metaConn.Close()

	log.Printf("Dynamic Sizing: Prepping SSD canvas for exactly %d bytes...\n", totalSize)

	file, err := os.Create("Received_Archive.zip")
	if err != nil {
		log.Fatal("Failed to create file on the disk", err)
	}
	defer file.Close()
	_ = file.Truncate(totalSize)

	// Setup our custom progress bar configuration
	progress := &ProgressCounter{
		Total:     totalSize,
		StartTime: time.Now(),
	}

	var wg sync.WaitGroup
	chunkSize := totalSize / int64(numStreams)

	for i := 0; i < numStreams; i++ {
		conn, err := listener.Accept()
		if err != nil {
			log.Println("Stream error:", err)
			continue
		}

		wg.Add(1)
		go func(c net.Conn) {
			defer wg.Done()
			defer c.Close()

			idBuffer := make([]byte, 1)
			_, err := io.ReadFull(c, idBuffer)
			if err != nil {
				log.Println("Failed to read stream ID:", err)
				return
			}
			realStreamID := int(idBuffer[0])

			offset := int64(realStreamID) * chunkSize

			workerFile, err := os.OpenFile("Received_Archive.zip", os.O_WRONLY, 0644)
			if err != nil {
				log.Println("Worker file error:", err)
				return
			}
			defer workerFile.Close()

			_, err = workerFile.Seek(offset, 0)
			if err != nil {
				log.Println("Worker seek error:", err)
				return
			}

			buf := make([]byte, 32*1024)
			for {
				nr, er := c.Read(buf)
				if nr > 0 {
					nw, ew := workerFile.Write(buf[0:nr])
					if nw > 0 {
						progress.Add(int64(nw))
					}
					if ew != nil {
						break
					}
				}
				if er != nil {
					break
				}
			}
		}(conn)
	}

	wg.Wait()
	log.Println("File Transfer Successfully Complete!")
}

// StartSender measures the real file and transmits the size envelope before data pipes engage
func StartSender(targetIP string, filePath string, numStreams int) {
	fileInfo, err := os.Stat(filePath)
	if err != nil {
		log.Fatal("Unable to find/open the file at the specified path", err)
	}

	fileSize := fileInfo.Size()
	chunkSize := fileSize / int64(numStreams)

	metaConn, err := net.Dial("tcp", targetIP+":8080")
	if err != nil {
		log.Fatal("Failed to connect to receiver for metadata handshake:", err)
	}
	
	sizeBuffer := make([]byte, 8)
	binary.BigEndian.PutUint64(sizeBuffer, uint64(fileSize))
	_, err = metaConn.Write(sizeBuffer)
	metaConn.Close()

	time.Sleep(50 * time.Millisecond)

	log.Printf("Slicing file into %d streams. Packing %d total bytes.\n", numStreams, fileSize)

	// Setup sender visual progress monitoring too
	progress := &ProgressCounter{
		Total:     fileSize,
		StartTime: time.Now(),
	}

	var wg sync.WaitGroup
	for i := 0; i < numStreams; i++ {
		wg.Add(1)
		go func(streamID int) {
			defer wg.Done()

			offset := chunkSize * int64(streamID)
			length := chunkSize
			if streamID == numStreams-1 {
				length = fileSize - offset
			}

			conn, err := net.Dial("tcp", targetIP+":8080")
			if err != nil {
				log.Println("Connection failed:", err)
				return
			}
			defer conn.Close()

			_, _ = conn.Write([]byte{byte(streamID)})

			file, err := os.Open(filePath)
			if err != nil {
				log.Println("Worker file error:", err)
				return
			}
			defer file.Close()

			_, _ = file.Seek(offset, 0)

			buf := make([]byte, 32*1024)
			var totalSent int64 = 0
			for totalSent < length {
				toRead := int64(len(buf))
				if length-totalSent < toRead {
					toRead = length - totalSent
				}

				nr, er := file.Read(buf[0:toRead])
				if nr > 0 {
					nw, ew := conn.Write(buf[0:nr])
					if nw > 0 {
						totalSent += int64(nw)
						progress.Add(int64(nw))
					}
					if ew != nil {
						break
					}
				}
				if er != nil {
					break
				}
			}
		}(i)
	}

	wg.Wait()
	log.Println("Data sent successfully.")
}