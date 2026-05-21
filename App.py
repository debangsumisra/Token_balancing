class LLMTokenManager:
    def __init__(self, tokens: list[str]):
        """
        Initializes the manager with a list of LLM API tokens.
        """
        # If the user passes a single string by mistake, wrap it in a list
        if isinstance(tokens, str):
            self.tokens = [tokens]
        else:
            # Store the list of strings in the instance variable
            self.tokens = list(tokens)
            
        # An index to keep track of token rotation
        self._current_index = 0

    def get_next_token(self) -> str:
        """
        Rotates through the tokens and returns the next one.
        Useful for load-balancing requests across multiple keys.
        """
        if not self.tokens:
            raise ValueError("No tokens available in the manager.")
            
        token = self.tokens[self._current_index]
        # Move index forward, wrapping around to 0 if we reach the end
        self._current_index = (self._current_index + 1) % len(self.tokens)
        return token

    def add_token(self, token: str) -> None:
        """Adds a new API token to the instance list."""
        if token and token not in self.tokens:
            self.tokens.append(token)

    def __repr__(self) -> str:
        """Returns a scannable string representation of the object."""
        return f"LLMTokenManager(total_tokens={len(self.tokens)})"


# --- Example Usage ---
if __name__ == "__main__":
    # 1. Defining a list of dummy LLM API tokens
    api_keys = [
        "sk-or-v1-a1b2c3d4...",
        "sk-or-v1-e5f6g7h8...",
        "sk-or-v1-i9j0k1l2..."
    ]
    
    # 2. Creating an instance of the class
    manager = LLMTokenManager(api_keys)
    
    # 3. Accessing the instance variable directly
    print("All stored tokens:", manager.tokens)
    print(manager)
    
    print("\n--- Simulating API Request Rotation ---")
    # 4. Rotating through tokens for 5 sequential model calls
    for i in range(5):
        active_token = manager.get_next_token()
        print(f"Request {i+1} using token: {active_token}")