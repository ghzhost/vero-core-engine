import { rpc as SorobanRpc } from "@stellar/stellar-sdk";
import { NonceManager } from "../nonce-manager";
import { RpcClient } from "../rpc-client";

describe("NonceManager", () => {
  it("serializes concurrent reserve and refresh calls for the same account", async () => {
    let getAccountCalls = 0;
    const rpc = new RpcClient(["http://test"]);
    rpc.call = async <T>(fn: (server: SorobanRpc.Server) => Promise<T>): Promise<T> => {
      return fn({
        getAccount: async () => {
          getAccountCalls++;
          const currentCall = getAccountCalls;
          // Simulate latency
          await new Promise(r => setTimeout(r, 50));
          return { sequenceNumber: () => (currentCall === 1 ? "100" : "200") };
        },
      } as unknown as SorobanRpc.Server);
    };

    const nm = new NonceManager(rpc);
    const account = "GACCOUNT123";

    // Start reserve
    const reservePromise = nm.reserve(account);
    // Concurrent refresh triggered while reserve is waiting on getAccount
    const refreshPromise = nm.refresh(account);

    const [reservedSeq] = await Promise.all([reservePromise, refreshPromise]);

    expect(reservedSeq).toBe(101n);
    // After refresh completed, next reserve should read the refreshed sequence (200 + 1 = 201)
    const nextSeq = await nm.reserve(account);
    expect(nextSeq).toBe(201n);
  });

  it("releases unused sequences correctly", async () => {
    const rpc = new RpcClient(["http://test"]);
    rpc.call = async <T>(fn: (server: SorobanRpc.Server) => Promise<T>): Promise<T> => {
      return fn({
        getAccount: async () => ({ sequenceNumber: () => "100" }),
      } as unknown as SorobanRpc.Server);
    };

    const nm = new NonceManager(rpc);
    const account = "GACCOUNT123";

    const seq1 = await nm.reserve(account);
    expect(seq1).toBe(101n);

    // Release seq1
    nm.release(account, seq1);

    const seq2 = await nm.reserve(account);
    expect(seq2).toBe(101n);
  });
});
