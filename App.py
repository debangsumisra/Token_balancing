import time

class LLMTokenManager:
    def __init__(self, tokens: list[str]):
        """
        Initializes the manager, transforming raw token strings into state-tracked dictionaries.
        """
        if isinstance(tokens, str):
            tokens = [tokens]
            
        # Store tokens as dictionaries tracking their operational state
        self.pool = []
        for t in tokens:
            self.add_token(t)
            
        self._current_index = 0

    def add_token(self, token: str) -> None:
        """Adds a new token with default active states."""
        if token and not any(t["key"] == token for t in self.pool):
            self.pool.append({
                "key": token,
                "is_active": True,
                "cooldown_until": 0.0  # Epoch timestamp float
            })

    def get_next_token(self) -> str:
        """
        Finds the next available token that is not cooling down.
        Loops through the entire pool once. Raises an error if all keys are exhausted.
        """
        if not self.pool:
            raise ValueError("No tokens available in the manager.")

        current_time = time.time()
        pool_size = len(self.pool)

        # Check keys sequentially starting from the last position
        for _ in range(pool_size):
            token_info = self.pool[self._current_index]
            
            # Check if cooldown has expired
            if not token_info["is_active"] and current_time >= token_info["cooldown_until"]:
                token_info["is_active"] = True
                print(f"🔄 [Manager] Token {token_info['key'][:12]}... cooldown expired. Reactivating.")

            # If the token is healthy, select it and advance index for next time
            if token_info["is_active"]:
                selected_token = token_info["key"]
                self._current_index = (self._current_index + 1) % pool_size
                return selected_token

            # Move to the next index if current one is on cooldown
            self._current_index = (self._current_index + 1) % pool_size

        # If the loop finishes without returning, all keys are dead
        raise ConnectionError("🛑 [Manager] ALL tokens are exhausted or cooling down!")

    def report_failure(self, token: str, cooldown_seconds: int = 60) -> None:
        """
        Call this method when your API client throws a 429 error.
        Flags the token as inactive for a specified duration.
        """
        for token_info in self.pool:
            if token_info["key"] == token:
                token_info["is_active"] = False
                token_info["cooldown_until"] = time.time() + cooldown_seconds
                print(f"⚠️ [Manager] Token {token[:12]}... flagged. Cooldown set for {cooldown_seconds}s.")
                return


# --- Simulating a Real-World Failure Scenario ---
if __name__ == "__main__":
    api_keys = ["token_ALPHA", "token_BRAVO", "token_CHARLIE"]
    manager = LLMTokenManager(api_keys)

    print("--- 1. Normal Rotation ---")
    for _ in range(3):
        print("Using:", manager.get_next_token())

    print("\n--- 2. Simulating a 429 Limit Hit on 'token_BRAVO' ---")
    # Your agent tried using BRAVO, but it failed with a rate limit
    failed_token = "token_BRAVO" 
    manager.report_failure(failed_token, cooldown_seconds=5) # 5 seconds for demonstration

    print("\n--- 3. Rotating Again (Notice BRAVO is automatically skipped) ---")
    for i in range(4):
        try:
            print(f"Request {i+1} using:", manager.get_next_token())
        except ConnectionError as e:
            print(e)

    print("\n--- 4. Waiting for cooldown to clear... ---")
    time.sleep(5)

    print("\n--- 5. Rotating After Cooldown (BRAVO should be back) ---")
    for i in range(3):
        print(f"Request {i+1} using:", manager.get_next_token())