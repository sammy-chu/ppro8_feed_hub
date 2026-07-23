class BaseScanner:
    name = "BASE"
    version = "v1.0"
    
    def evaluate(self, indicator_data: dict) -> dict:
        """
        Evaluate the indicator data.
        Returns a dict if it matches (or partially matches with a score),
        e.g. {'score': 75, 'conditions': {'cond_1': True, ...}}
        Return None if the basic prerequisites are not met (score 0).
        """
        raise NotImplementedError
