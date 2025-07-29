from mysock import Socket_manager, Connection

def main():
    manager = Socket_manager()
    
    manager.create_connection(1, "10.26.1.87")
    
    conn = manager.pool.get(1)
    
    conn.establish()
    
    conn.write(["Hello\n", 1, "World\n", 10])
    response = conn.read()
    print(f"Response: {response}")
    
    conn.close()

if __name__ == "__main__":
    main()