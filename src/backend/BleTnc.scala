package org.aprsdroid.app

import _root_.android.Manifest
import _root_.android.bluetooth._
import _root_.android.bluetooth.le.{ScanCallback, ScanResult}
import _root_.android.content.Context
import _root_.android.content.pm.PackageManager
import _root_.android.os.Build
import _root_.android.util.Log
import _root_.androidx.core.content.ContextCompat
import _root_.java.io.{InputStream, OutputStream}
import _root_.java.util.UUID
import _root_.java.util.concurrent.{LinkedBlockingQueue, TimeUnit}
import _root_.java.util.concurrent.atomic.AtomicBoolean
import _root_.java.util.concurrent.atomic.AtomicInteger

import _root_.net.ab0oo.aprs.parser._

/**
 * KISS over Bluetooth LE (GATT) for a BF_Writer CD22 style K-head BLE bridge.
 *
 * Service 0xFF00:
 *   0xFF02 write without response, host -> radio
 *   0xFF01 indicate, radio -> host
 *   0xAE10 module UART baud rate, u32 little-endian Hz.  The factory value is
 *          00 00 00 00 (forwards nothing) and it is volatile, so it is written
 *          to 38400 (00 96 00 00) on every connection before indications are
 *          enabled.  The radio's K-head UART is fixed at 38400.
 *   0xAE01/0xAE02 are a BLE-level loopback and are never used here.
 */
class BleTnc(service : AprsService, prefs : PrefsWrapper) extends AprsBackend(prefs) {
	val TAG = "APRSdroid.Ble"

	val SVC_UUID   = UUID.fromString("0000ff00-0000-1000-8000-00805f9b34fb")
	val CH_WRITE   = UUID.fromString("0000ff02-0000-1000-8000-00805f9b34fb")
	val CH_NOTIFY  = UUID.fromString("0000ff01-0000-1000-8000-00805f9b34fb")
	val CH_BAUD    = UUID.fromString("0000ae10-0000-1000-8000-00805f9b34fb")
	val CCCD_UUID  = UUID.fromString("00002902-0000-1000-8000-00805f9b34fb")
	val BAUD_38400 = Array[Byte](0x00.toByte, 0x96.toByte, 0x00.toByte, 0x00.toByte)

	val SCAN_TIMEOUT_MS    = 15000L
	val CONNECT_TIMEOUT_S  = 25
	val RECONNECT_DELAY_MS = 3000L

	val bluetoothManager = service.getSystemService(Context.BLUETOOTH_SERVICE).asInstanceOf[BluetoothManager]

	var thread : BleThread = null

	@volatile var running = false
	@volatile var gatt : BluetoothGatt = null
	@volatile var pipe : BytePipe = null
	@volatile var outQueue : BleOutputStream = null
	@volatile var proto : TncProto = null
	@volatile var chunkSize = 20
	@volatile var writerRunning = false
	var writerThread : Thread = null

	val setupDone = new AtomicBoolean(false)
	val setupResult = new LinkedBlockingQueue[String]()

	def log(s : String) {
		service.postAddPost(StorageDatabase.Post.TYPE_INFO, R.string.post_info, s)
	}

	def logError(s : String) {
		service.postAddPost(StorageDatabase.Post.TYPE_ERROR, R.string.post_error, s)
	}

	def start() = {
		if (thread == null) {
			if (checkPermissions() && checkAdapter()) {
				running = true
				thread = new BleThread()
				thread.start()
			}
		}
		false
	}

	def checkPermissions() : Boolean = {
		val missing =
			if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.S) {
				ContextCompat.checkSelfPermission(service, Manifest.permission.BLUETOOTH_CONNECT) != PackageManager.PERMISSION_GRANTED ||
				ContextCompat.checkSelfPermission(service, Manifest.permission.BLUETOOTH_SCAN) != PackageManager.PERMISSION_GRANTED
			} else if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.M) {
				ContextCompat.checkSelfPermission(service, Manifest.permission.ACCESS_FINE_LOCATION) != PackageManager.PERMISSION_GRANTED
			} else {
				false
			}
		if (missing) {
			service.postAbort(service.getString(R.string.ble_error_permissions))
			return false
		}
		true
	}

	def checkAdapter() : Boolean = {
		val adapter = if (bluetoothManager != null) bluetoothManager.getAdapter else null
		if (adapter == null) {
			service.postAbort(service.getString(R.string.bt_error_unsupported))
			return false
		}
		if (!adapter.isEnabled) {
			service.postAbort(service.getString(R.string.bt_error_disabled))
			return false
		}
		if (Build.VERSION.SDK_INT < Build.VERSION_CODES.LOLLIPOP) {
			service.postAbort("BLE requires Android 5.0 or later")
			return false
		}
		true
	}

	def update(packet : APRSPacket) : String = {
		val p = proto
		if (p == null)
			return "BLE not connected"
		try {
			p.writePacket(packet)
			"BLE OK"
		} catch {
			case e : Exception =>
				Log.d(TAG, "update: " + e.toString())
				"BLE disconnected"
		}
	}

	def stop() {
		running = false
		stopWriter()
		closeGatt()
		val p = pipe
		if (p != null)
			p.closePipe()
		val t = thread
		if (t != null) {
			t.interrupt()
			try { t.join(500) } catch { case _ : InterruptedException => }
		}
		val pr = proto
		if (pr != null) {
			try { pr.stop() } catch { case _ : Exception => }
			proto = null
		}
	}

	/** Blocking byte queue fed by onCharacteristicChanged and read by KissProto. */
	class BytePipe extends InputStream {
		private val q = new java.util.ArrayDeque[Byte]()
		private var closed = false

		def feed(data : Array[Byte]) {
			if (data == null || data.length == 0)
				return
			this.synchronized {
				if (closed)
					return
				var i = 0
				while (i < data.length) {
					q.addLast(data(i))
					i += 1
				}
				notifyAll()
			}
		}

		def closePipe() {
			this.synchronized {
				closed = true
				notifyAll()
			}
		}

		override def read() : Int = this.synchronized {
			while (q.isEmpty && !closed) {
				try { wait() } catch { case _ : InterruptedException => }
			}
			if (q.isEmpty) -1 else (q.removeFirst().byteValue() & 0xff)
		}

		override def available() : Int = this.synchronized { q.size() }
	}

	/** Queues KISS frames for the writer thread; never blocks the caller. */
	class BleOutputStream extends OutputStream {
		val queue = new LinkedBlockingQueue[Array[Byte]]()

		override def write(b : Int) : Unit = {
			write(Array[Byte](b.toByte), 0, 1)
		}

		override def write(b : Array[Byte]) : Unit = {
			if (b != null && b.length > 0)
				queue.offer(java.util.Arrays.copyOf(b, b.length))
		}

		override def write(b : Array[Byte], off : Int, len : Int) : Unit = {
			if (b != null && len > 0)
				queue.offer(java.util.Arrays.copyOfRange(b, off, off + len))
		}

		override def flush() : Unit = {}
	}

	def startWriter() {
		val out = outQueue
		if (out == null)
			return
		writerRunning = true
		val t = new Thread("APRSdroid BLE writer") {
			override def run() {
				while (writerRunning && running) {
					try {
						val chunk = out.queue.poll(100, TimeUnit.MILLISECONDS)
						if (chunk != null) {
							var off = 0
							while (off < chunk.length && writerRunning && running) {
								val n = math.min(chunkSize, chunk.length - off)
								val piece = java.util.Arrays.copyOfRange(chunk, off, off + n)
								var sent = false
								while (!sent && writerRunning && running) {
									sent = writeChunk(piece)
									if (!sent)
										Thread.sleep(5)
								}
								off += n
								if (off < chunk.length && writerRunning && running)
									Thread.sleep(10)
							}
						}
					} catch {
						case _ : InterruptedException => // stopping
						case e : Exception => Log.d(TAG, "writer: " + e.toString())
					}
				}
			}
		}
		t.setDaemon(true)
		t.start()
		writerThread = t
	}

	def stopWriter() {
		writerRunning = false
		val t = writerThread
		if (t != null) {
			t.interrupt()
			try { t.join(200) } catch { case _ : InterruptedException => }
		}
		writerThread = null
		val out = outQueue
		if (out != null)
			out.queue.clear()
	}

	def writeChunk(piece : Array[Byte]) : Boolean = {
		val g = gatt
		if (g == null)
			return false
		val svc = g.getService(SVC_UUID)
		if (svc == null)
			return false
		val ch = svc.getCharacteristic(CH_WRITE)
		if (ch == null)
			return false
		this.synchronized {
			ch.setWriteType(BluetoothGattCharacteristic.WRITE_TYPE_NO_RESPONSE)
			ch.setValue(piece)
			g.writeCharacteristic(ch)
		}
	}

	def signalSetup(res : String) {
		if (setupDone.compareAndSet(false, true))
			setupResult.offer(res)
	}

	def failSetup(msg : String) {
		Log.d(TAG, "BLE setup failed: " + msg)
		signalSetup("err:" + msg)
		val g = gatt
		if (g != null) {
			try { g.disconnect() } catch { case _ : Exception => }
		}
	}

	def enableNotify(g : BluetoothGatt, ch : BluetoothGattCharacteristic) {
		if (!g.setCharacteristicNotification(ch, true)) {
			failSetup("setCharacteristicNotification failed")
			return
		}
		val d = ch.getDescriptor(CCCD_UUID)
		if (d == null) {
			signalSetup("ok")
			return
		}
		val indicate = (ch.getProperties & BluetoothGattCharacteristic.PROPERTY_INDICATE) != 0
		d.setValue(if (indicate) BluetoothGattDescriptor.ENABLE_INDICATION_VALUE
		           else BluetoothGattDescriptor.ENABLE_NOTIFICATION_VALUE)
		if (!g.writeDescriptor(d))
			failSetup("CCCD write failed to start")
	}

	val gattCallback = new BluetoothGattCallback {
		override def onConnectionStateChange(g : BluetoothGatt, status : Int, newState : Int) {
			if (g != gatt)
				return
			Log.d(TAG, "onConnectionStateChange status=" + status + " state=" + newState)
			if (newState == BluetoothProfile.STATE_CONNECTED) {
				if (!g.discoverServices())
					failSetup("discoverServices failed to start")
			} else if (newState == BluetoothProfile.STATE_DISCONNECTED) {
				if (!setupDone.get)
					failSetup("disconnected (status " + status + ")")
				val p = pipe
				if (p != null)
					p.closePipe()
			}
		}

		override def onServicesDiscovered(g : BluetoothGatt, status : Int) {
			if (g != gatt)
				return
			if (status != BluetoothGatt.GATT_SUCCESS) {
				failSetup("service discovery status " + status)
				return
			}
			val svc = g.getService(SVC_UUID)
			if (svc == null) {
				failSetup("service FF00 not found")
				return
			}
			val chWrite = svc.getCharacteristic(CH_WRITE)
			val chNotify = svc.getCharacteristic(CH_NOTIFY)
			if (chWrite == null || chNotify == null) {
				failSetup("FF02/FF01 not found")
				return
			}
			val chBaud = svc.getCharacteristic(CH_BAUD)
			if (chBaud == null) {
				log("BLE: no AE10 register, skipping UART baud write")
				enableNotify(g, chNotify)
			} else {
				chBaud.setWriteType(BluetoothGattCharacteristic.WRITE_TYPE_DEFAULT)
				chBaud.setValue(BAUD_38400)
				if (!g.writeCharacteristic(chBaud))
					failSetup("AE10 write failed to start")
			}
		}

		override def onCharacteristicWrite(g : BluetoothGatt, ch : BluetoothGattCharacteristic, status : Int) {
			if (g != gatt)
				return
			if (ch.getUuid == CH_BAUD) {
				if (status != BluetoothGatt.GATT_SUCCESS) {
					failSetup("AE10 write status " + status)
					return
				}
				log("BLE: adapter UART set to 38400 (AE10)")
				val svc = g.getService(SVC_UUID)
				val chNotify = if (svc != null) svc.getCharacteristic(CH_NOTIFY) else null
				if (chNotify == null)
					failSetup("FF01 not found")
				else
					enableNotify(g, chNotify)
			}
		}

		override def onDescriptorWrite(g : BluetoothGatt, d : BluetoothGattDescriptor, status : Int) {
			if (g != gatt)
				return
			if (d.getUuid == CCCD_UUID) {
				if (status == BluetoothGatt.GATT_SUCCESS) {
					try { g.requestMtu(185) } catch { case _ : Exception => }
					signalSetup("ok")
				} else {
					failSetup("CCCD write status " + status)
				}
			}
		}

		override def onCharacteristicChanged(g : BluetoothGatt, ch : BluetoothGattCharacteristic) {
			if (g != gatt)
				return
			if (ch.getUuid == CH_NOTIFY) {
				val p = pipe
				if (p != null)
					p.feed(ch.getValue)
			}
		}

		override def onCharacteristicChanged(g : BluetoothGatt, ch : BluetoothGattCharacteristic, value : Array[Byte]) {
			if (g != gatt)
				return
			if (ch.getUuid == CH_NOTIFY) {
				val p = pipe
				if (p != null)
					p.feed(value)
			}
		}

		override def onMtuChanged(g : BluetoothGatt, mtu : Int, status : Int) {
			if (status == BluetoothGatt.GATT_SUCCESS) {
				chunkSize = math.max(20, mtu - 3)
				Log.d(TAG, "MTU " + mtu + ", chunk " + chunkSize)
			}
		}
	}

	def closeGatt() {
		val g = gatt
		gatt = null
		if (g != null) {
			try { g.disconnect() } catch { case _ : Exception => }
			try { g.close() } catch { case _ : Exception => }
		}
	}

	def deviceName(dev : BluetoothDevice, result : ScanResult) : String = {
		var nm : String = null
		try { nm = dev.getName } catch { case _ : SecurityException => }
		if (nm == null && result != null && result.getScanRecord != null)
			nm = result.getScanRecord.getDeviceName
		nm
	}

	def connectDevice(dev : BluetoothDevice) : Boolean = {
		val g =
			if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.M)
				dev.connectGatt(service, false, gattCallback, BluetoothDevice.TRANSPORT_LE)
			else
				dev.connectGatt(service, false, gattCallback)
		if (g == null)
			false
		else {
			gatt = g
			true
		}
	}

	def connectAndSetup() : String = {
		setupDone.set(false)
		setupResult.clear()
		chunkSize = 20
		pipe = new BytePipe()
		outQueue = new BleOutputStream()

		val adapter = bluetoothManager.getAdapter
		if (adapter == null)
			return "err:no Bluetooth adapter"
		if (!adapter.isEnabled)
			return "err:Bluetooth is off"

		val mac = prefs.getString("ble.mac", "").trim
		val nameFilter = prefs.getString("ble.name", "BF_Writer").trim

		try {
			if (mac.length > 0) {
				val dev = adapter.getRemoteDevice(mac)
				log("BLE: connecting to " + mac)
				if (!connectDevice(dev))
					return "err:connectGatt failed"
			} else {
				val scanner = adapter.getBluetoothLeScanner
				if (scanner == null)
					return "err:BLE scanner unavailable"
				val found = new LinkedBlockingQueue[BluetoothDevice]()
				val failed = new AtomicInteger(0)
				val cb = new ScanCallback {
					override def onScanResult(callbackType : Int, result : ScanResult) {
						if (result == null || result.getDevice == null)
							return
						val dev = result.getDevice
						val nm = deviceName(dev, result)
						val matchName =
							if (nameFilter.length > 0)
								nm != null && nm.toLowerCase.contains(nameFilter.toLowerCase)
							else {
								val rec = result.getScanRecord
								rec != null && rec.getServiceUuids != null &&
									rec.getServiceUuids.contains(new android.os.ParcelUuid(SVC_UUID))
							}
						if (matchName) {
							if (found.offer(dev))
								log("BLE: found " + (if (nm != null) nm else "(no name)") + " " + dev.getAddress)
						}
					}
					override def onScanFailed(errorCode : Int) {
						failed.set(errorCode)
					}
				}
				var dev : BluetoothDevice = null
				try {
					scanner.startScan(cb)
					log("BLE: scanning for '" + nameFilter + "'")
					val deadline = System.currentTimeMillis() + SCAN_TIMEOUT_MS
					while (dev == null && running && failed.get == 0 && System.currentTimeMillis() < deadline)
						dev = found.poll(250, TimeUnit.MILLISECONDS)
				} finally {
					try { scanner.stopScan(cb) } catch { case _ : Exception => }
				}
				if (!running)
					return "err:stopped"
				if (failed.get != 0)
					return "err:BLE scan failed (code " + failed.get + ")"
				if (dev == null)
					return "err:BLE adapter '" + nameFilter + "' not found"
				log("BLE: connecting to " + dev.getAddress)
				if (!connectDevice(dev))
					return "err:connectGatt failed"
			}
			val res = setupResult.poll(CONNECT_TIMEOUT_S, TimeUnit.SECONDS)
			if (res == null) {
				closeGatt()
				return "err:BLE connect timeout"
			}
			if (res != "ok")
				closeGatt()
			res
		} catch {
			case e : SecurityException =>
				closeGatt()
				"err:" + e.toString
			case e : Exception =>
				closeGatt()
				"err:" + e.toString
		}
	}

	def sleepQuiet(ms : Long) {
		try { Thread.sleep(ms) } catch { case _ : InterruptedException => }
	}

	class BleThread extends Thread("APRSdroid BLE connection") {
		override def run() {
			var first = true
			while (running) {
				val res =
					try { connectAndSetup() }
					catch { case e : Exception => "err:" + e.toString }
				if (!running)
					return
				if (res != "ok") {
					Log.d(TAG, "BLE: " + res)
					val msg = if (res.startsWith("err:")) res.substring(4) else res
					closeGatt()
					if (first) {
						service.postAbort(msg)
						running = false
					} else {
						logError("BLE: " + msg)
						service.postLinkOff(R.string.p_link_ble)
						sleepQuiet(RECONNECT_DELAY_MS)
					}
				} else {
					var ok = true
					try {
						proto = AprsBackend.instanciateProto(service, pipe, outQueue)
						startWriter()
						if (first) {
							first = false
							service.postPosterStarted()
						} else {
							service.postLinkOn(R.string.p_link_ble)
						}
						while (running) {
							val line = proto.readPacket()
							Log.d(TAG, "recv: " + line)
							service.postSubmit(line)
						}
					} catch {
						case e : IllegalArgumentException =>
							service.postAbort(e.getMessage)
							running = false
							ok = false
						case e : Exception =>
							Log.d(TAG, "BLE read: " + e.toString())
							if (running) {
								service.postLinkOff(R.string.p_link_ble)
								logError("BLE: " + e.toString())
							}
					} finally {
						stopWriter()
						closeGatt()
						val p = pipe
						if (p != null)
							p.closePipe()
						proto = null
					}
					if (!ok)
						running = false
					else if (running)
						sleepQuiet(RECONNECT_DELAY_MS)
				}
			}
			Log.d(TAG, "BleThread exit")
		}
	}
}
