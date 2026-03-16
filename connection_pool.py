import threading,time,queue
class Connection:
    _counter=0
    def __init__(self):
        Connection._counter+=1; self.id=Connection._counter; self.in_use=False; self.created=time.time()
    def execute(self,query): return f"Result from conn-{self.id}: {query}"
    def close(self): pass
class ConnectionPool:
    def __init__(self,min_size=2,max_size=10,factory=Connection):
        self.min=min_size; self.max=max_size; self.factory=factory
        self.pool=queue.Queue(); self.size=0; self.lock=threading.Lock()
        for _ in range(min_size): self._create()
    def _create(self):
        conn=self.factory(); self.pool.put(conn); self.size+=1
    def acquire(self,timeout=5):
        try: conn=self.pool.get(timeout=timeout)
        except queue.Empty:
            with self.lock:
                if self.size<self.max: self._create(); return self.pool.get()
            raise RuntimeError("Pool exhausted")
        conn.in_use=True; return conn
    def release(self,conn):
        conn.in_use=False; self.pool.put(conn)
    def stats(self):
        return {'total':self.size,'available':self.pool.qsize(),'in_use':self.size-self.pool.qsize()}
if __name__=="__main__":
    pool=ConnectionPool(min_size=2,max_size=5)
    c1=pool.acquire(); c2=pool.acquire()
    assert pool.stats()=={'total':2,'available':0,'in_use':2}
    r=c1.execute("SELECT 1")
    assert "Result" in r
    pool.release(c1)
    assert pool.stats()['available']==1
    c3=pool.acquire()  # reuses c1
    assert c3.id==c1.id
    pool.release(c2); pool.release(c3)
    print(f"Pool stats: {pool.stats()}")
    print("All tests passed!")
