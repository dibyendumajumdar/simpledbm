package org.simpledbm.samples.usermanual.im;

import java.nio.ByteBuffer;

import org.simpledbm.common.api.key.IndexKey;
import org.simpledbm.common.api.key.IndexKeyFactory;

public class IntegerKeyFactory implements IndexKeyFactory {

	public IndexKey maxIndexKey(int containerId) {
		return IntegerKey.createMaxKey();
	}

	public IndexKey minIndexKey(int containerId) {
		return IntegerKey.createMinKey();
	}

	public IndexKey newIndexKey(int containerId) {
		return IntegerKey.createNullKey();
	}

	@Override
	public IndexKey newIndexKey(int containerId, ByteBuffer bb) {
		IntegerKey key = new IntegerKey();
		key.retrieve(bb);
		return key;
	}

	@Override
	public IndexKey parseIndexKey(int containerId, String s) {
		IntegerKey key = new IntegerKey();
		key.parseString(s);
		return key;
	}
}
