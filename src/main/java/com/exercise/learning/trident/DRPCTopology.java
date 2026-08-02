package com.exercise.learning.trident;

import org.apache.storm.Config;
import org.apache.storm.LocalCluster;
import org.apache.storm.LocalDRPC;
import org.apache.storm.trident.TridentTopology;
import org.apache.storm.trident.operation.builtin.Count;
import org.apache.storm.tuple.Fields;

public class DRPCTopology {

	public static void main(String[] args) throws Exception {
		
		LocalDRPC drpc = new LocalDRPC(); 

		TridentTopology topology = new TridentTopology();
		
		topology.newDRPCStream("split", drpc)
				.each(new Fields("args"), 
						new SplitFunction(),
						new Fields("word_split"))
				.groupBy(new Fields("word_split"))
				.aggregate(new Count(), new Fields("count"));
				//.each(new Fields("word_split" , "count"), new Debug());
		
		Config conf = new Config();
		conf.setDebug(true);
		//conf.put("fileToRead", "sample-trident.txt");
		
		LocalCluster cluster = new LocalCluster();
		cluster.submitTopology("Trident-Topology", conf, topology.build());
		
		for (String word : new String [] {"a very very short book", "this is a sentence in a book" }) {
			System.out.println("Result for " + word + ": " + drpc.execute("split", word));
		}
		
		cluster.shutdown();
	}
}
