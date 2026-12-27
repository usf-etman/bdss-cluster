yarn --daemon start nodemanager

if [ "$HOSTNAME" == "worker4" ]; then
    # start history server
    echo "starting Spark History Server"
	hdfs dfs -mkdir /spark-history
	hdfs dfs -chmod 1777 /spark-history
    start-history-server.sh
	
	# start jupyter notebook
	echo "Starting Jupyter Notebook"
	python3 -m notebook --NotebookApp.token='' --NotebookApp.password='' --no-browser --ip=0.0.0.0 --port=8000
fi

# start datanode daemon
exec hdfs datanode