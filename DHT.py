import socket 
import threading
import os
import time
import hashlib
import json
import random


class Node:
	def __init__(self, host, port):
		self.stop = False
		self.host = host
		self.port = port
		self.M = 16
		self.N = 2**self.M
		self.key = self.hasher(host+str(port))
		# You will need to kill this thread when leaving, to do so just set self.stop = True
		threading.Thread(target = self.listener).start()
		self.files = []
		self.backUpFiles = []
		if not os.path.exists(host+"_"+str(port)):
			os.mkdir(host+"_"+str(port))
		'''
		------------------------------------------------------------------------------------
		DO NOT EDIT ANYTHING ABOVE THIS LINE
		'''
		# Set value of the following variables appropriately to pass Intialization test
		self.successor = (host, port)
		self.predecessor = (host, port)
		# additional state variables
		self.successor_key = self.key
		self.predecessor_key = self.key
		threading.Thread(target = self.ping).start()
		self.second_successor = (self.host, self.port)
		self.second_successor_key = self.key

	def hasher(self, key):
		'''
		DO NOT EDIT THIS FUNCTION.
		You can use this function as follow:
			For a node: self.hasher(node.host+str(node.port))
			For a file: self.hasher(file)
		'''
		return int(hashlib.md5(key.encode()).hexdigest(), 16) % self.N


	def handleConnection(self, client, addr):
		'''
		 Function to handle each inbound connection, called as a thread from the listener.
		'''
		# while True:
		message = client.recv(1024)
		message = message.decode('utf-8')
		
		if (message):
			# try:
			parsed_message = json.loads(message)
			msg_type = parsed_message["msg_type"]

			if (msg_type == "join_request"):
				self.lookup(parsed_message["requester_addr"], parsed_message["key"], "node", "")
			elif (msg_type == "lookup_request_node"):
				self.lookup(parsed_message["requester_addr"], parsed_message["requester_key"], "node", "")
			elif (msg_type == "lookup_result_node"):
				self.handle_lookup_node(parsed_message)
			elif (msg_type == "ping"):
				self.handle_ping(parsed_message)
			elif (msg_type == "ping_ack"):
				self.handle_ping_ack(parsed_message)
				self.ping_count = 0
			elif (msg_type == "lookup_request_file"):
				self.lookup(parsed_message["requester_addr"], parsed_message["requester_key"], "file", parsed_message["file_name"])
			elif (msg_type == "lookup_result_file"):
				self.handle_lookup_file(parsed_message)
			elif (msg_type == "receive_file"):
				self.files.append(parsed_message["file_name"])
				self.recieveFile(client, "localhost" + "_" + str(self.port) + "/" + parsed_message["file_name"])
				self.send_file_for_backup(parsed_message["file_name"])
			elif (msg_type == "lookup_request_fileget"):
				self.lookup(parsed_message["requester_addr"], parsed_message["requester_key"], "fileget", parsed_message["file_name"])
			elif (msg_type == "lookup_result_fileget"):
				self.handle_lookup_fileget(parsed_message)
			elif (msg_type == "file_query"):
				self.handle_file_query(parsed_message)
			elif (msg_type == "transfer_files"):
				self.handle_transfer_files(parsed_message)
			elif (msg_type == "save_file"):
				self.files.append(parsed_message["file_name"])
			elif (msg_type == "lookup_request_file_rehash"):
				self.lookup(parsed_message["requester_addr"], parsed_message["requester_key"], "file_rehash", parsed_message["file_name"])
			elif (msg_type == "lookup_result_file_rehash"):
				self.handle_lookup_rehash(parsed_message)
			elif (msg_type == "leaving_update_successor"):
				self.successor = parsed_message["successor"]
				self.successor_key = parsed_message["successor_key"]
			elif (msg_type == "leaving_update_predecessor"):
				self.predecessor = parsed_message["predecessor"]
				self.predecessor_key = parsed_message["predecessor_key"]
			elif (msg_type == "backup_file"):
				self.backUpFiles.append(parsed_message["file_name"])
				self.recieveFile(client, "localhost" + "_" + str(self.port) + "/" + parsed_message["file_name"])
			elif (msg_type == "use_backup"):
				for file_name in self.backUpFiles:
					self.files.append(file_name)
					self.backUpFiles.remove(file_name)

	def listener(self):
		'''
		We have already created a listener for you, any connection made by other nodes will be accepted here.
		For every inbound connection we spin a new thread in the form of handleConnection function. You do not need
		to edit this function. If needed you can edit signature of handleConnection function, but nothing more.
		'''
		# print((self.host, self.port))
		listener = socket.socket()
		listener.bind((self.host, self.port))
		listener.listen(10)
		while not self.stop:
			client, addr = listener.accept()
			threading.Thread(target = self.handleConnection, args = (client, addr)).start()
		print ("Shutting down node:", self.host, self.port)
		try:
			listener.shutdown(2)
			listener.close()
		except:
			listener.close()

	def join(self, joiningAddr):
		'''
		This function handles the logic of a node joining. This function should do a lot of things such as:
		Update successor, predecessor, getting files, back up files. SEE MANUAL FOR DETAILS.
		'''
		if (joiningAddr != ""):
			sock = self.make_socket(joiningAddr)
			message = {
				"msg_type": "join_request",
				"requester_addr": (self.host, self.port),
				"key": self.key
			}

			self.send_message(message, sock)
			sock.close()

	def put(self, fileName):
		'''
		This function should first find node responsible for the file given by fileName, then send the file over the socket to that node
		Responsible node should then replicate the file on appropriate node. SEE MANUAL FOR DETAILS. Responsible node should save the files
		in directory given by host_port e.g. "localhost_20007/file.py".
		'''
		fileKey = self.hasher(fileName)

		self.lookup((self.host, self.port), fileKey, "file", fileName)
		
	def get(self, fileName):
		'''
		This function finds node responsible for file given by fileName, gets the file from responsible node, saves it in current directory
		i.e. "./file.py" and returns the name of file. If the file is not present on the network, return None.
		'''
		fileKey = self.hasher(fileName)

		self.lookup((self.host, self.port), fileKey, "fileget", fileName)
		time.sleep(1)

		if (os.path.exists(fileName)):
			return fileName
		else:
			return None

		
	def leave(self):
		'''
		When called leave, a node should gracefully leave the network i.e. it should update its predecessor that it is leaving
		it should send its share of file to the new responsible node, close all the threads and leave. You can close listener thread
		by setting self.stop flag to True
		'''
		for file_name in self.files:
			file = open("localhost" + "_" + str(self.port) + "/" + file_name, "r")
			lines = file.readlines()
			file_to_write = open("localhost" + "_" + str(self.successor[1]) + "/" + file_name, "w")
			file_to_write.writelines(lines)
			file.close()
			file_to_write.close()

			message = {
				"msg_type": "save_file",
				"file_name": file_name
			}

			sock = self.make_socket(self.successor)
			self.send_message(message, sock)

		message = {
			"msg_type": "leaving_update_successor",
			"successor": self.successor,
			"successor_key": self.successor_key
		}

		sock = self.make_socket(self.predecessor)
		self.send_message(message, sock)

		message = {
			"msg_type": "leaving_update_predecessor",
			"predecessor": self.predecessor,
			"predecessor_key": self.predecessor_key
		}

		sock = self.make_socket(self.successor)
		self.send_message(message, sock)

		for file_name in self.files:
			message = {
				"msg_type": "backup_file",
				"file_name": file_name
			}

			sock = self.make_socket(self.second_successor)
			self.send_message(message, sock)

			time.sleep(0.5)
			self.sendFile(sock, "localhost" + "_" + str(self.port) + "/" + file_name)

		# time.sleep(1)
		self.stop = True

	def sendFile(self, soc, fileName):
		''' 
		Utility function to send a file over a socket
			Arguments:	soc => a socket object
						fileName => file's name including its path e.g. NetCen/PA3/file.py
		'''
		fileSize = os.path.getsize(fileName)
		soc.send(str(fileSize).encode('utf-8'))
		soc.recv(1024).decode('utf-8')
		with open(fileName, "rb") as file:
			contentChunk = file.read(1024)
			while contentChunk!="".encode('utf-8'):
				soc.send(contentChunk)
				contentChunk = file.read(1024)
		# file.close()
		soc.close()

	def recieveFile(self, soc, fileName):
		'''
		Utility function to recieve a file over a socket
			Arguments:	soc => a socket object
						fileName => file's name including its path e.g. NetCen/PA3/file.py
		'''
		data = soc.recv(1024).decode('utf-8')
		if not (data == ''):
			fileSize = int(data)
			soc.send("ok".encode('utf-8'))
			contentRecieved = 0
			file = open(fileName, "wb")
			while contentRecieved < fileSize:
				contentChunk = soc.recv(1024)
				contentRecieved += len(contentChunk)
				file.write(contentChunk)
			file.close()

	def kill(self):
		# DO NOT EDIT THIS, used for code testing
		self.stop = True

	def lookup(self, requester_addr, requester_key, param, file_name):
		if (self.successor_key == self.predecessor_key): # corner case for 2 nodes
			if (self.key < self.successor_key):
				if (requester_key < self.successor_key and requester_key > self.key):
					message = {
						"msg_type": "lookup_result_" + param,
						"successor": self.successor,
						"successor_key": self.successor_key,
						"requester_addr": requester_addr, # this is the node that made the join request
						"requester_key": requester_key,
						"file_name": file_name
					}

					sock = self.make_socket(requester_addr)
					self.send_message(message, sock)
					sock.close()
				else:
					message = {
						"msg_type": "lookup_result_" + param,
						"successor": (self.host, self.port),
						"successor_key": self.key,
						"requester_addr": requester_addr, # this is the node that made the join request
						"requester_key": requester_key,
						"file_name": file_name
					}

					sock = self.make_socket(requester_addr)
					self.send_message(message, sock)
					sock.close()
			else:
				if (requester_key < self.key and requester_key > self.successor_key):
					message = {
						"msg_type": "lookup_result_" + param,
						"successor": (self.host, self.port),
						"successor_key": self.key,
						"requester_addr": requester_addr, # this is the node that made the join request
						"requester_key": requester_key,
						"file_name": file_name
					}

					sock = self.make_socket(requester_addr)
					self.send_message(message, sock)
					sock.close()
				else:
					message = {
						"msg_type": "lookup_result_" + param,
						"successor": self.successor,
						"successor_key": self.successor_key,
						"requester_addr": requester_addr, # this is the node that made the join request
						"requester_key": requester_key,
						"file_name": file_name
					}

					sock = self.make_socket(requester_addr)
					self.send_message(message, sock)
					sock.close()
		elif (self.key < self.successor_key and self.successor_key < requester_key):
			message = {
				"msg_type": "lookup_request_" + param,
				"requester_addr": requester_addr, # this is the node that made the join request
				"requester_key": requester_key,
				"file_name": file_name
			}

			sock = self.make_socket(self.successor)
			self.send_message(message, sock)
			sock.close()
		elif (requester_key < self.key and requester_key > self.predecessor_key):
			message = {
				"msg_type": "lookup_result_" + param,
				"successor": (self.host, self.port),
				"successor_key": self.key,
				"requester_addr": requester_addr, # this is the node that made the join request
				"requester_key": requester_key,
				"file_name": file_name
			}

			sock = self.make_socket(requester_addr)
			self.send_message(message, sock)
			sock.close()
		elif (requester_key < self.key and requester_key < self.successor_key):
			if (self.key > self.successor_key):
				message = {
					"msg_type": "lookup_result_" + param,
					"successor": self.successor,
					"successor_key": self.successor_key,
					"requester_addr": requester_addr, # this is the node that made the join request
					"requester_key": requester_key,
					"file_name": file_name
				}

				sock = self.make_socket(requester_addr)
				self.send_message(message, sock)
				sock.close()
			else:
				message = {
					"msg_type": "lookup_request_" + param,
					"requester_addr": requester_addr, # this is the node that made the join request
					"requester_key": requester_key,
					"file_name": file_name
				}

				sock = self.make_socket(self.successor)
				self.send_message(message, sock)
				sock.close()
		elif (requester_key < self.key and requester_key > self.successor_key):
			message = {
				"msg_type": "lookup_request_" + param,
				"requester_addr": requester_addr, # this is the node that made the join request
				"requester_key": requester_key,
				"file_name": file_name
			}

			sock = self.make_socket(self.successor)
			self.send_message(message, sock)
			sock.close()
		else:
			message = {
				"msg_type": "lookup_result_" + param,
				"successor": self.successor,
				"successor_key": self.successor_key,
				"requester_addr": requester_addr, # this is the node that made the join request
				"requester_key": requester_key,
				"file_name": file_name
			}

			sock = self.make_socket(requester_addr)
			self.send_message(message, sock)
			sock.close()

	def send_message(self, message, soc):
		message_json = json.dumps(message)
		soc.send(message_json.encode('utf-8'))

	def ping(self):
		while not self.stop:
			time.sleep(0.5)
			if (self.successor != (self.host, self.port)):
				message =  {
					"msg_type": "ping",
					"sender_addr": (self.host, self.port),
					"sender_key": self.key,
					"is_new_conn": False
				}

				count = 0
				while True:
					try:
						count += 1
						sock = self.make_socket(self.successor)
						self.send_message(message, sock)
						sock.close()
						break
					except:
						time.sleep(0.5)

						if (count > 3):
							self.successor = self.second_successor
							self.successor_key = self.second_successor_key

							self.send_backup_message()

							message =  {
								"msg_type": "ping",
								# "predecessor": self.predecessor,
								# "predecessor_key": self.predecessor_key,
								"sender_addr": (self.host, self.port),
								"sender_key": self.key,
								"is_new_conn": True
							}

							sock = self.make_socket(self.successor)
							self.send_message(message, sock)
							sock.close()
							count = 0
							# send to second successor, if it up
							break

						continue

	def make_socket(self, addr):
		sock = socket.socket()
		sock.connect((addr[0], addr[1]))
		return sock

	def handle_lookup_node(self, parsed_message):
		successor = (parsed_message["successor"][0], parsed_message["successor"][1])
		self.successor = (successor)
		self.successor_key = parsed_message["successor_key"]

		message =  {
			"msg_type": "ping",
			"sender_addr": (self.host, self.port),
			"sender_key": self.key,
			"is_new_conn": True
		}

		sock = self.make_socket(self.successor)
		self.send_message(message, sock)
		sock.close()

	def handle_ping(self, parsed_message):
		sender_addr = (parsed_message["sender_addr"][0], parsed_message["sender_addr"][1])
		is_two_corner_case = False

		if (self.predecessor == (self.host, self.port) and self.successor == (self.host, self.port)):
			is_two_corner_case = True

		if (parsed_message["is_new_conn"]): # if a new node is joining, and it is the new predecessor of the current node
			self.predecessor = sender_addr
			self.predecessor_key = parsed_message["sender_key"]
			self.handle_transfer_files(parsed_message)

			if (self.successor == (self.host, self.port)): # corner case when there is only one node and a second is joining and pinging its new successor
				self.successor = sender_addr
				self.successor_key = parsed_message["sender_key"]
		
		if (self.predecessor == (self.host, self.port)):
			self.predecessor = sender_addr
			self.predecessor_key = parsed_message["sender_key"]

		message = {
			"msg_type": "ping_ack",
			"sender": (self.host, self.port),
			"sender_key": self.key,
			"predecessor": self.predecessor,
			"predecessor_key": self.predecessor_key,
			"is_two_corner_case": is_two_corner_case,
			"successor": self.successor,
			"successor_key": self.successor_key
		}

		try:
			sock = self.make_socket(sender_addr)
			self.send_message(message, sock)
			sock.close()
		except: # predecessor has failed, do nothing
			pass

	def handle_ping_ack(self, parsed_message):
		predecessor = (parsed_message["predecessor"][0], parsed_message["predecessor"][1])

		if (parsed_message["is_two_corner_case"]): # corner case of 2 nodes
			self.predecessor = (parsed_message["sender"][0], parsed_message["sender"][1])
			self.predecessor_key = parsed_message["sender_key"]
		elif (predecessor != (self.host, self.port)):
			self.successor = predecessor
			self.successor_key = parsed_message["predecessor_key"]
		self.second_successor = parsed_message["successor"]
		self.second_successor_key = parsed_message["successor_key"]

	def handle_lookup_file(self, parsed_message):
		successor = (parsed_message["successor"][0], parsed_message["successor"][1])

		message = {
			"msg_type": "receive_file",
			"successor": successor,
			"file_name": parsed_message["file_name"]
		}

		sock = self.make_socket(successor)
		self.send_message(message, sock)
		time.sleep(0.5)
		self.sendFile(sock, parsed_message["file_name"])

	def is_in_band(self, key):
		lower = self.key
		upper = self.successor_key
		if (upper < self.key):
			upper = self.key + self.successor_key

		for i in range(lower, upper):
			if (key == i):
				return True

		return False

	def handle_lookup_fileget(self, parsed_message):
		successor = (parsed_message["successor"][0], parsed_message["successor"][1])

		message = {
			"msg_type": "file_query",
			"file_name": parsed_message["file_name"]
		}

		sock = self.make_socket(successor)
		self.send_message(message, sock)
		sock.close()

	def handle_file_query(self, parsed_message):
		file_name = parsed_message["file_name"]
		if (file_name in self.files):
			file = open("localhost" + "_" + str(self.port) + "/" + file_name, "r")
			lines = file.readlines()
			file_to_write = open(file_name, "w")
			file_to_write.writelines(lines)
			file.close()
			file_to_write.close()

	def send_transfer_file_query(self):
		message = {
			"msg_type": "transfer_files",
			"addr": (self.host, self.port),
			"key": self.key
		}

		sock = self.make_socket(self.successor)
		self.send_message(message, sock)
		sock.close()

	def handle_transfer_files(self, parsed_message):
		time.sleep(1) # wait for the pinging to complete
		for file_name in self.files:
			self.lookup((self.host, self.port), self.hasher(file_name), "file_rehash", file_name)

	def handle_lookup_rehash(self, parsed_message):
		file_name = parsed_message["file_name"]
		if parsed_message["successor_key"] == self.predecessor_key:
			self.files.remove(file_name)
			message = {
				"msg_type": "receive_file",
				"successor": self.predecessor,
				"file_name": parsed_message["file_name"]
			}

			sock = self.make_socket(self.predecessor)
			self.send_message(message, sock)
			time.sleep(0.5)
			self.sendFile(sock, "localhost" + "_" + str(self.port) + "/" + parsed_message["file_name"])
			self.backUpFiles.append(file_name)

	def send_file_for_backup(self, file_name):
		message = {
			"msg_type": "backup_file",
			"file_name": file_name
		}

		sock = self.make_socket(self.successor)
		self.send_message(message, sock)

		time.sleep(0.5)
		self.sendFile(sock, "localhost" + "_" + str(self.port) + "/" + file_name)

	def send_backup_message(self):
		sock = self.make_socket(self.successor)
		use_backup_message = {
			"msg_type": "use_backup"
		}

		self.send_message(use_backup_message, sock)
		sock.close()