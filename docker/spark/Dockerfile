FROM spark:3.4.1

USER root

RUN pip install numpy pandas scikit-learn kafka-python

RUN mkdir -p /home/spark/.ivy2/cache

RUN chown -R spark:spark /home/spark/.ivy2

USER spark