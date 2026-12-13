/**
 * DO NOT REMOVE COPYRIGHT NOTICES OR THIS HEADER.
 *
 * Contributor(s):
 *
 * The Original Software is SimpleDBM (www.simpledbm.org).
 * The Initial Developer of the Original Software is Dibyendu Majumdar.
 *
 * Portions Copyright 2005-2014 Dibyendu Majumdar. All Rights Reserved.
 *
 * The contents of this file are subject to the terms of the
 * Apache License Version 2 (the "APL"). You may not use this
 * file except in compliance with the License. A copy of the
 * APL may be obtained from:
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Alternatively, the contents of this file may be used under the terms of
 * either the GNU General Public License Version 2 or later (the "GPL"), or
 * the GNU Lesser General Public License Version 2.1 or later (the "LGPL"),
 * in which case the provisions of the GPL or the LGPL are applicable instead
 * of those above. If you wish to allow use of your version of this file only
 * under the terms of either the GPL or the LGPL, and not to allow others to
 * use your version of this file under the terms of the APL, indicate your
 * decision by deleting the provisions above and replace them with the notice
 * and other provisions required by the GPL or the LGPL. If you do not delete
 * the provisions above, a recipient may use your version of this file under
 * the terms of any one of the APL, the GPL or the LGPL.
 *
 * Copies of GPL and LGPL may be obtained from:
 * http://www.gnu.org/licenses/license-list.html
 */
package org.simpledbm.rss.api.loc;

import org.simpledbm.common.api.registry.Storable;
import org.simpledbm.rss.api.tx.Lockable;

/**
 * Location represents a pointer value that will be stored with an IndexKey in
 * an Index. The pointer is used to locate the Tuple (row) that is associated
 * with the IndexKey.
 * <p>
 * A location is both an index value and a lock key. Keep its identity
 * immutable. Index entries can share a location and locks may remain
 * held after the page containing it is released.
 * <p>
 * Within one location type, comparison must return zero exactly when
 * the locations are equal. Equal locations must have the same hash code.
 * A non-unique index uses this order to distinguish entries with equal
 * keys. Storage and reconstruction must preserve this identity.
 * 
 * @author Dibyendu Majumdar
 * @since Oct-2005
 */
public interface Location extends Lockable, Storable, Comparable<Location> {
    /**
     * Returns the first implementation-specific coordinate for diagnostics.
     * The two coordinates alone need not identify a location uniquely.
     */
    int getX();

    /**
     * Returns the second implementation-specific coordinate for diagnostics.
     */
    int getY();
}
