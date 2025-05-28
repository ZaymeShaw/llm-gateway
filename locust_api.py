from locust import HttpUser, task

class ApiUser(HttpUser):

    @task
    def inference(self):
        # Example: Send request for S1 by default, or parameterize this for more complex tests
        headers = {"X-Scenario": "S1"}
        # Example JSON body, ensure 'name' field matches what downstream might expect or what you modify
        json_body = {"prompt": "This is a test for S1", "scenario_id": "S1", "stream": False}
        self.client.post("/gateway/infer", json=json_body, headers=headers)

    # @task(2) # Make S3 requests more frequent for testing overflow
    # def inference_s3(self):
    #     headers = {"X-Scenario": "S3"}
    #     json_body = {"prompt": "This is a test for S3 to overflow", "name": "S3"}
    #     self.client.post("/gateway/infer", json=json_body, headers=headers)
    #
    # @task
    # def inference_s2(self):
    #     headers = {"X-Scenario": "S2"}
    #     json_body = {"prompt": "This is a test for S2", "name": "S2"}
    #     self.client.post("/gateway/infer", json=json_body, headers=headers)

# To run locust:
# locust -f limit/locust_api.py --host=http://localhost:8000