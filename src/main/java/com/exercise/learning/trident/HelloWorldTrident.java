package com.exercise.learning.trident;

import org.apache.storm.Config;
import org.apache.storm.LocalCluster;
import org.apache.storm.StormSubmitter;
import org.apache.storm.generated.AlreadyAliveException;
import org.apache.storm.generated.AuthorizationException;
import org.apache.storm.generated.InvalidTopologyException;
import org.apache.storm.trident.TridentTopology;
import org.apache.storm.trident.operation.builtin.Debug;
import org.apache.storm.tuple.Fields;

import com.exercise.learning.WordReader;

public class HelloWorldTrident {

	public static void main(String[] args) throws AlreadyAliveException, InvalidTopologyException, AuthorizationException, InterruptedException {
		TridentTopology topology = new TridentTopology();
		
		topology.newStream("lines", new WordReader())
				.each(new Fields("word"), new SplitFunction(),
						new Fields("word_split"))
				.each(new Fields("word_split"), new Debug());
		
		Config conf = new Config();
		conf.setDebug(true);
		conf.put("fileToRead", "sample-trident.txt");
		
		if(args.length != 0 && args[0].equalsIgnoreCase("remote")) {
			StormSubmitter.submitTopology("Trident-Topology", conf, topology.build());
		} else {
			LocalCluster cluster = new LocalCluster();
			try {
				cluster.submitTopology("Trident-Topology", conf, topology.build());
				Thread.sleep(10000);
			} finally {
				cluster.shutdown();
			}
		}
	}

}
