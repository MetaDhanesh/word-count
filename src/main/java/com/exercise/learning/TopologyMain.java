package com.exercise.learning;

import org.apache.storm.Config;
import org.apache.storm.LocalCluster;
import org.apache.storm.topology.TopologyBuilder;

public class TopologyMain {

	public static void main(String[] args) {
		
		TopologyBuilder builder = new TopologyBuilder();
		builder.setSpout("word-reader", new WordReader());
		builder.setBolt("word-counter", new WordCounter(), 2).
			//shuffleGrouping("word-reader");
			//fieldsGrouping("word-reader", new Fields("word"));
			//allGrouping("word-reader");
			customGrouping("word-reader", new AlphaGrouping());

		Config conf = new Config();
		conf.put("fileToRead", "sample.txt");
		conf.put("dirToWrite", "wordCountOutput/");
		conf.setDebug(true);
		
		//LocalCluster
		LocalCluster cluster = new LocalCluster();
		try {
			cluster.submitTopology("WordCounter-Topology", conf, builder.createTopology());
			Thread.sleep(10000);
		} catch (InterruptedException e) {
			e.printStackTrace();
		} finally {
			cluster.shutdown();
		}
	}

}
