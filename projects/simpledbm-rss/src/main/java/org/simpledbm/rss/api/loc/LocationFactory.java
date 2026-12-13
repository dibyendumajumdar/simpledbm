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

import java.nio.ByteBuffer;

/**
 * Creates values of one location type. An index must use the same
 * location encoding and ordering when it is reopened.
 * 
 * @author Dibyendu Majumdar
 * @since Oct-2005
 */
public interface LocationFactory {

    /**
     * Creates the default location. A B-tree scan uses this as the
     * lower bound when the caller supplies no starting location.
     */
    Location newLocation();

    /**
     * Reads one location at the current position and advances by its
     * stored length. The result must remain valid when the buffer is reused.
     * 
     * @param bb ByteBuffer that wraps the input byte stream
     */
    Location newLocation(ByteBuffer bb);

    /**
     * Reconstructs a location from its {@code toString()} representation.
     * This form is intended for diagnostics and test data.
     */
    Location newLocation(String s);

}
