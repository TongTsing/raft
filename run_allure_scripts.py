import os
import subprocess

def run_allure_serve():
    # 设置环境变量
    os.environ["ALLURE_SERVER_HOST"] = "0.0.0.0"
    os.environ["ALLURE_SERVER_PORT"] = "8080"
    
    # 运行 allure serve 命令
    subprocess.run(["allure", "serve", "allure-results", "--host", "0.0.0.0", "--port", "8080"])
